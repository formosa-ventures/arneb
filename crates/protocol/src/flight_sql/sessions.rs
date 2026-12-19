//! Short-lived login and prepared statement state for one listener.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::{Request, Status};
use uuid::Uuid;

use crate::auth::{decode_basic, is_token_shaped, BasicAuthenticator, BasicVerdict, ScramVerifier};
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};

const MAX_LOGINS: usize = 1024;
const MAX_HANDLES: usize = 4096;
const MAX_PER_SESSION: usize = 64;
const LIFETIME: Duration = Duration::from_secs(3600);
const HANDLE_LIFETIME: Duration = Duration::from_secs(900);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum SessionId {
    Connection(Uuid),
    Login(Uuid),
}

pub(super) struct FlightSqlSession {
    pub user: String,
    pub(super) owner: SessionId,
    pub(super) revoked: watch::Receiver<()>,
    pub(super) timeout: Option<Duration>,
    catalog: Option<String>,
    schema: Option<String>,
}

impl FlightSqlSession {
    pub fn engine_session(&self) -> arneb_engine::Session {
        arneb_engine::Session::new(self.user.clone())
            .with_catalog(self.catalog.clone())
            .with_schema(self.schema.clone())
    }
}

struct Login {
    lifetime: watch::Sender<()>,
    user: String,
    verifier: ScramVerifier,
    expires: Instant,
}

pub(super) struct BoundStatement {
    pub sql: String,
    pub _memory: arneb_common::memory_pool::MemoryReservation,
}

#[derive(Clone)]
pub(super) struct PreparedStatement {
    pub template: Arc<arneb_engine::ParameterTemplate>,
    pub upload: Arc<tokio::sync::Mutex<()>>,
    pub parameters: arrow::datatypes::SchemaRef,
    pub bound: Option<Arc<BoundStatement>>,
    expires: Instant,
}

#[derive(Default)]
struct State {
    logins: HashMap<Uuid, Arc<Login>>,
    prepared: HashMap<SessionId, HashMap<Uuid, PreparedStatement>>,
    handles: usize,
}

impl State {
    fn forget(&mut self, owner: SessionId) {
        if let SessionId::Login(id) = owner {
            self.logins.remove(&id);
        }

        if let Some(group) = self.prepared.remove(&owner) {
            self.handles -= group.len();
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        self.logins.retain(|_, l| l.expires > now);

        self.handles = 0;
        self.prepared.retain(|owner, group| {
            if let SessionId::Login(id) = owner {
                if !self.logins.contains_key(id) {
                    return false;
                }
            }
            group.retain(|_, p| p.expires > now);
            self.handles += group.len();
            !group.is_empty()
        });
    }
}

#[derive(Default)]
pub(super) struct Sessions(Mutex<State>);

fn unauthorized() -> Status {
    Status::unauthenticated("invalid or expired Flight SQL credentials")
}

fn header<T>(request: &Request<T>) -> Result<&str, Status> {
    request
        .metadata()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(unauthorized)
}

impl Sessions {
    pub async fn login<T: Sync>(
        &self,
        auth: &BasicAuthenticator,
        request: &Request<T>,
    ) -> Result<Uuid, Status> {
        // Go Flight clients (including ADBC) omit the Base64 padding.
        let value = header(request)?;
        let (user, password) = decode_basic(value, &STANDARD)
            .or_else(|| decode_basic(value, &STANDARD_NO_PAD))
            .ok_or_else(unauthorized)?;

        // A short-lived login must never outlive a revoked API token.
        if is_token_shaped(&password) {
            return Err(unauthorized());
        }
        let verifier = auth.password_verifier(&user);
        match auth.check(&user, &password).await {
            BasicVerdict::Invalid => return Err(unauthorized()),
            BasicVerdict::Overloaded => return Err(Status::resource_exhausted("login queue full")),
            BasicVerdict::Valid => {}
        }
        let verifier = verifier.ok_or_else(unauthorized)?;
        if auth.password_verifier(&user).as_ref() != Some(&verifier) {
            return Err(unauthorized());
        }

        let mut state = self.0.lock().unwrap();
        if state.logins.len() >= MAX_LOGINS {
            state.expire();
        }
        if state.logins.len() >= MAX_LOGINS {
            return Err(Status::resource_exhausted("too many Flight SQL sessions"));
        }

        let id = Uuid::new_v4();
        state.logins.insert(
            id,
            Arc::new(Login {
                lifetime: watch::channel(()).0,
                user,
                verifier,
                expires: Instant::now() + LIFETIME,
            }),
        );
        Ok(id)
    }

    pub fn caller<T>(
        &self,
        auth: Option<&BasicAuthenticator>,
        request: &Request<T>,
    ) -> Result<FlightSqlSession, Status> {
        let option = |name: &'static str| {
            request
                .metadata()
                .get(name)
                .map(|v| {
                    v.to_str()
                        .map_err(|_| Status::invalid_argument("invalid session header"))
                })
                .transpose()
        };

        let timeout = option("x-arneb-statement-timeout")?
            .map(arneb_common::duration::parse_time_limit)
            .transpose()
            .map_err(Status::invalid_argument)?
            .flatten();
        let catalog = option("x-arneb-catalog")?.map(str::to_owned);
        let schema = option("x-arneb-schema")?.map(str::to_owned);

        let connection = || {
            request
                .extensions()
                .get::<Arc<ConnectionSession>>()
                .ok_or_else(unauthorized)
        };
        let make = |user, owner, revoked| FlightSqlSession {
            user,
            owner,
            revoked,
            timeout,
            catalog,
            schema,
        };

        let Some(auth) = auth else {
            let conn = connection()?;
            return Ok(make(
                "anonymous".into(),
                conn.owner,
                conn.lifetime.subscribe(),
            ));
        };

        let (scheme, bearer) = header(request)?.split_once(' ').ok_or_else(unauthorized)?;
        if !scheme.eq_ignore_ascii_case("Bearer") {
            return Err(unauthorized());
        }

        if is_token_shaped(bearer) {
            let user = auth.token_owner(bearer).ok_or_else(unauthorized)?;
            let conn = connection()?;
            // A connection can carry one direct API identity. Never retain the token.
            if conn.api_user.get_or_init(|| user.clone()) != &user {
                return Err(unauthorized());
            }
            return Ok(make(user, conn.owner, conn.lifetime.subscribe()));
        }

        let id = Uuid::parse_str(bearer).map_err(|_| unauthorized())?;
        let owner = SessionId::Login(id);
        let login = self
            .0
            .lock()
            .unwrap()
            .logins
            .get(&id)
            .cloned()
            .ok_or_else(unauthorized)?;

        if login.expires <= Instant::now()
            || auth.password_verifier(&login.user).as_ref() != Some(&login.verifier)
        {
            self.0.lock().unwrap().forget(owner);
            return Err(unauthorized());
        }
        Ok(make(login.user.clone(), owner, login.lifetime.subscribe()))
    }

    pub fn logout(&self, caller: &FlightSqlSession) {
        self.0.lock().unwrap().forget(caller.owner);
    }

    pub fn prepare(
        &self,
        caller: &FlightSqlSession,
        template: arneb_engine::ParameterTemplate,
        parameters: arrow::datatypes::SchemaRef,
    ) -> Result<Uuid, Status> {
        let mut state = self.0.lock().unwrap();
        let full = |s: &State| {
            s.handles >= MAX_HANDLES
                || s.prepared
                    .get(&caller.owner)
                    .is_some_and(|group| group.len() >= MAX_PER_SESSION)
        };

        // The periodic reaper normally clears expired handles. Reclaim early
        // only when a quota would otherwise reject this statement.
        if full(&state) {
            state.expire();
            if full(&state) {
                return Err(Status::resource_exhausted("too many prepared statements"));
            }
        }

        if let SessionId::Login(id) = caller.owner {
            if state
                .logins
                .get(&id)
                .is_none_or(|l| l.expires <= Instant::now())
            {
                return Err(unauthorized());
            }
        }

        let handle = Uuid::new_v4();
        state.prepared.entry(caller.owner).or_default().insert(
            handle,
            PreparedStatement {
                template: Arc::new(template),
                upload: Arc::default(),
                parameters,
                bound: None,
                expires: Instant::now() + HANDLE_LIFETIME,
            },
        );
        state.handles += 1;
        Ok(handle)
    }

    pub fn with_statement<T>(
        &self,
        caller: &FlightSqlSession,
        handle: &[u8],
        action: impl FnOnce(&mut PreparedStatement) -> T,
    ) -> Result<T, Status> {
        let id = Uuid::from_slice(handle).map_err(|_| missing())?;
        let mut state = self.0.lock().unwrap();
        let stmt = state
            .prepared
            .get_mut(&caller.owner)
            .and_then(|g| g.get_mut(&id))
            .filter(|p| p.expires > Instant::now())
            .ok_or_else(missing)?;
        Ok(action(stmt))
    }

    pub fn close_statement(&self, caller: &FlightSqlSession, handle: &[u8]) -> Result<(), Status> {
        let id = Uuid::from_slice(handle).map_err(|_| missing())?;
        let mut state = self.0.lock().unwrap();
        let group = state.prepared.get_mut(&caller.owner).ok_or_else(missing)?;
        let statement = group.remove(&id).ok_or_else(missing)?;
        if group.is_empty() {
            state.prepared.remove(&caller.owner);
        }
        state.handles -= 1;

        if statement.expires <= Instant::now() {
            return Err(missing());
        }
        Ok(())
    }

    pub fn reap(&self) {
        self.0.lock().unwrap().expire();
    }

    #[cfg(test)]
    pub(super) fn count(&self) -> usize {
        self.0.lock().unwrap().handles
    }
}

fn missing() -> Status {
    Status::not_found("unknown or expired prepared statement")
}

// Tonic retains the connection info for the lifetime of the transport and
// clones it into each request. Never infer a session from a reusable address.
pub(super) struct ConnectionSession {
    owner: SessionId,
    sessions: Arc<Sessions>,
    lifetime: watch::Sender<()>,
    api_user: std::sync::OnceLock<String>,
}

impl ConnectionSession {
    pub fn new(sessions: Arc<Sessions>) -> Self {
        Self {
            owner: SessionId::Connection(Uuid::new_v4()),
            lifetime: watch::channel(()).0,
            api_user: Default::default(),
            sessions,
        }
    }
}

impl Drop for ConnectionSession {
    fn drop(&mut self) {
        self.sessions.0.lock().unwrap().forget(self.owner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CredentialSource;
    use base64::Engine as _;
    use tonic::Code;

    #[derive(Debug)]
    struct Credentials(Mutex<Option<ScramVerifier>>);

    impl CredentialSource for Credentials {
        fn scram_verifiers(&self, _: &str) -> Vec<ScramVerifier> {
            self.0.lock().unwrap().clone().into_iter().collect()
        }

        fn verify_password(&self, _: &str, password: &str) -> bool {
            self.0
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|v| v.verify_password(password))
        }

        fn verify_token(&self, token: &str) -> Option<String> {
            (token == test_token() && self.0.lock().unwrap().is_some()).then(|| "reader".into())
        }

        fn user_count(&self) -> usize {
            usize::from(self.0.lock().unwrap().is_some())
        }
    }

    fn test_token() -> String {
        format!("arneb_0123456789abcdef_{}", "x".repeat(43))
    }

    #[test]
    fn bearer_api_token_is_checked_for_every_rpc() {
        let credentials = Arc::new(Credentials(Mutex::new(Some(
            ScramVerifier::generate("password").unwrap(),
        ))));
        let auth = BasicAuthenticator::new(credentials.clone()).unwrap();
        let sessions = Arc::new(Sessions::default());
        let mut req = request(format!("Bearer {}", test_token()));
        req.extensions_mut()
            .insert(Arc::new(ConnectionSession::new(sessions.clone())));

        assert_eq!(sessions.caller(Some(&auth), &req).unwrap().user, "reader");
        *credentials.0.lock().unwrap() = None;
        assert_eq!(
            sessions.caller(Some(&auth), &req).err().unwrap().code(),
            Code::Unauthenticated
        );
    }

    fn request(value: String) -> Request<()> {
        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert("authorization", value.parse().unwrap());
        request
    }

    #[tokio::test(start_paused = true)]
    async fn login_accepts_padded_and_unpadded_basic_credentials() {
        let credentials = Arc::new(Credentials(Mutex::new(Some(
            ScramVerifier::generate("p:w").unwrap(),
        ))));
        let auth = BasicAuthenticator::new(credentials).unwrap();
        let sessions = Sessions::default();

        for encoding in [STANDARD, STANDARD_NO_PAD] {
            let basic = request(format!("Basic {}", encoding.encode("reader:p:w")));
            let login = sessions.login(&auth, &basic).await.unwrap();

            let bearer = request(format!("Bearer {login}"));
            let caller = sessions.caller(Some(&auth), &bearer).unwrap();
            assert_eq!(caller.user, "reader");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn login_is_revoked_on_password_change_removal_logout_and_expiry() {
        let credentials = Arc::new(Credentials(Mutex::new(None)));
        let web = BasicAuthenticator::new(credentials.clone()).unwrap();
        let auth = web.sibling();
        let sessions = Sessions::default();

        for reason in ["changed", "removed", "logout", "expired"] {
            *credentials.0.lock().unwrap() = Some(ScramVerifier::generate("password").unwrap());
            web.forget_user("reader");
            let basic = request(format!("Basic {}", STANDARD.encode("reader:password")));
            let login = sessions.login(&auth, &basic).await.unwrap();
            let bearer = request(format!("Bearer {login}"));
            let caller = sessions.caller(Some(&auth), &bearer).unwrap();
            sessions
                .prepare(
                    &caller,
                    arneb_engine::ParameterTemplate::parse("SELECT 1").unwrap(),
                    arrow::datatypes::Schema::empty().into(),
                )
                .unwrap();

            match reason {
                "changed" => {
                    *credentials.0.lock().unwrap() = Some(ScramVerifier::generate("new").unwrap())
                }
                "removed" => *credentials.0.lock().unwrap() = None,
                "logout" => sessions.logout(&caller),
                _ => tokio::time::advance(LIFETIME).await,
            }

            if matches!(reason, "changed" | "removed") {
                web.forget_user("reader");
                let rejected = sessions.login(&auth, &basic).await.unwrap_err();
                assert_eq!(rejected.code(), Code::Unauthenticated, "{reason}");
            }

            let error = sessions.caller(Some(&auth), &bearer).err().unwrap();
            assert_eq!(error.code(), Code::Unauthenticated, "{reason}");
            assert_eq!(sessions.count(), 0, "{reason}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn handles_are_bounded_isolated_and_expire() {
        let sessions = Sessions::default();
        let client = || FlightSqlSession {
            user: "anonymous".into(),
            timeout: None,
            catalog: None,
            schema: None,
            revoked: watch::channel(()).1,
            owner: SessionId::Connection(Uuid::new_v4()),
        };
        let a = client();
        let b = client();

        let id = sessions
            .prepare(
                &a,
                arneb_engine::ParameterTemplate::parse("SELECT 1").unwrap(),
                arrow::datatypes::Schema::empty().into(),
            )
            .unwrap();

        assert_eq!(
            sessions
                .close_statement(&b, id.as_bytes())
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            &**sessions
                .with_statement(&a, id.as_bytes(), |stmt| stmt.clone())
                .unwrap()
                .template
                .sql(),
            "SELECT 1"
        );

        for _ in 1..MAX_PER_SESSION {
            sessions
                .prepare(
                    &a,
                    arneb_engine::ParameterTemplate::parse("SELECT 2").unwrap(),
                    arrow::datatypes::Schema::empty().into(),
                )
                .unwrap();
        }
        assert_eq!(
            sessions
                .prepare(
                    &a,
                    arneb_engine::ParameterTemplate::parse("SELECT 3").unwrap(),
                    arrow::datatypes::Schema::empty().into()
                )
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
        sessions
            .prepare(
                &b,
                arneb_engine::ParameterTemplate::parse("SELECT 4").unwrap(),
                arrow::datatypes::Schema::empty().into(),
            )
            .unwrap();

        tokio::time::advance(HANDLE_LIFETIME).await;
        assert_eq!(
            sessions
                .with_statement(&a, id.as_bytes(), |stmt| stmt.clone())
                .err()
                .unwrap()
                .code(),
            Code::NotFound
        );

        sessions.reap();
        assert_eq!(sessions.count(), 0);
    }
}
