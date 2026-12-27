//! Short-lived login and prepared statement state for one listener.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::{Request, Status};
use uuid::Uuid;

use crate::auth::{decode_basic, is_token_shaped, BasicAuthenticator, BasicVerdict, ScramVerifier};
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};

const MAX_LOGINS: usize = 1024;
const MAX_LOGINS_PER_USER: usize = 64;
const MAX_HANDLES_PER_USER: usize = 256;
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
    pub(super) anonymous: bool,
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
    used: Instant,
    connections: Vec<Weak<ConnectionSession>>,
}

impl Login {
    fn touch(&mut self, connection: Option<&Arc<ConnectionSession>>) {
        self.used = Instant::now();
        self.connections
            .retain(|c: &Weak<ConnectionSession>| c.strong_count() > 0);

        if let Some(connection) = connection.map(Arc::downgrade) {
            if !self.connections.iter().any(|c| c.ptr_eq(&connection)) {
                self.connections.push(connection);
            }
        }
    }

    // Never upgrade here: dropping the last reference locks the registry.
    fn connected(&self) -> bool {
        self.connections
            .iter()
            .any(|c: &Weak<ConnectionSession>| c.strong_count() > 0)
    }
}

pub(super) struct BoundStatement {
    pub sql: String,
    pub _memory: arneb_common::memory_pool::MemoryReservation,
}

pub(super) struct PreparedStatement {
    pub template: Arc<arneb_engine::ParameterTemplate>,
    pub upload: Arc<tokio::sync::Mutex<()>>,
    pub parameters: arrow::datatypes::SchemaRef,
    pub bound: Option<Arc<BoundStatement>>,
    expires: Instant,
}

struct PreparedGroup {
    user: String,
    statements: HashMap<Uuid, PreparedStatement>,
}

#[derive(Default)]
struct State {
    logins: HashMap<Uuid, Login>,
    prepared: HashMap<SessionId, PreparedGroup>,
    handles: usize,
}

impl State {
    // The periodic reaper normally clears expired entries. Reclaim early
    // only if the request would otherwise be rejected. Some drivers (JDBC)
    // close their connection without ending the session, so then drop the
    // least recently used `reclaimable` logins that have no open connection.
    fn check_quota(
        &mut self,
        full: impl Fn(&State) -> bool,
        reclaimable: impl Fn(&State, SessionId, &Login) -> bool,
        message: &'static str,
    ) -> Result<(), Status> {
        if !full(self) {
            return Ok(());
        }

        self.expire();

        while full(self) {
            let abandoned = self
                .logins
                .iter()
                .map(|(id, login): (&Uuid, &Login)| (SessionId::Login(*id), login))
                .filter(|(id, login)| !login.connected() && reclaimable(self, *id, login))
                .min_by_key(|(_, login)| login.used)
                .map(|(id, _)| id)
                .ok_or_else(|| Status::resource_exhausted(message))?;

            self.forget(abandoned);
        }

        Ok(())
    }

    fn forget(&mut self, owner: SessionId) {
        if let SessionId::Login(id) = owner {
            self.logins.remove(&id);
        }

        if let Some(group) = self.prepared.remove(&owner) {
            self.handles -= group.statements.len();
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        self.logins
            .retain(|_: &Uuid, login: &mut Login| login.expires > now);

        self.handles = 0;
        self.prepared
            .retain(|owner: &SessionId, group: &mut PreparedGroup| {
                if let SessionId::Login(id) = owner {
                    if !self.logins.contains_key(id) {
                        return false;
                    }
                }
                group
                    .statements
                    .retain(|_: &Uuid, statement: &mut PreparedStatement| statement.expires > now);
                self.handles += group.statements.len();
                !group.statements.is_empty()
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
        .and_then(|v: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>| v.to_str().ok())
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

        // A password change during verification must invalidate this login.
        let verifier = auth.password_verifier(&user);

        match auth.check(&user, &password).await {
            BasicVerdict::Invalid => return Err(unauthorized()),
            BasicVerdict::Overloaded => return Err(Status::resource_exhausted("login queue full")),
            BasicVerdict::Valid { .. } => {}
        }

        let verifier = verifier.ok_or_else(unauthorized)?;

        if auth.password_verifier(&user).as_ref() != Some(&verifier) {
            return Err(unauthorized());
        }

        let mut state = self.0.lock().unwrap();
        let full = |s: &State| {
            s.logins.len() >= MAX_LOGINS
                || s.logins
                    .values()
                    .filter(|login: &&Login| login.user == user)
                    .count()
                    >= MAX_LOGINS_PER_USER
        };

        let reclaimable =
            |s: &State, _, login: &Login| login.user == user || s.logins.len() >= MAX_LOGINS;

        state.check_quota(full, reclaimable, "too many Flight SQL sessions")?;

        let id = Uuid::new_v4();
        let mut login = Login {
            lifetime: watch::channel(()).0,
            user,
            verifier,
            expires: Instant::now() + LIFETIME,
            used: Instant::now(),
            connections: Vec::new(),
        };
        login.touch(request.extensions().get::<Arc<ConnectionSession>>());
        state.logins.insert(id, login);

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
                .map(
                    |v: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>| {
                        v.to_str()
                            .map_err(|_: tonic::metadata::errors::ToStrError| {
                                Status::invalid_argument("invalid session header")
                            })
                    },
                )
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
        let make =
            |user: String, owner: SessionId, revoked: watch::Receiver<()>| FlightSqlSession {
                user,
                anonymous: auth.is_none(),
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

        let id = Uuid::parse_str(bearer).map_err(|_: uuid::Error| unauthorized())?;
        let owner = SessionId::Login(id);
        let (user, verifier, expires, revoked) = {
            let mut state = self.0.lock().unwrap();
            let login = state.logins.get_mut(&id).ok_or_else(unauthorized)?;
            login.touch(request.extensions().get::<Arc<ConnectionSession>>());

            (
                login.user.clone(),
                login.verifier.clone(),
                login.expires,
                login.lifetime.subscribe(),
            )
        };

        if expires <= Instant::now() || auth.password_verifier(&user).as_ref() != Some(&verifier) {
            self.0.lock().unwrap().forget(owner);

            return Err(unauthorized());
        }

        Ok(make(user, owner, revoked))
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
                || (!caller.anonymous
                    && s.prepared
                        .values()
                        .filter(|group: &&PreparedGroup| group.user == caller.user)
                        .map(|group: &PreparedGroup| group.statements.len())
                        .sum::<usize>()
                        >= MAX_HANDLES_PER_USER)
        };
        let session_full = |s: &State| {
            s.prepared
                .get(&caller.owner)
                .is_some_and(|group: &PreparedGroup| group.statements.len() >= MAX_PER_SESSION)
        };
        let reclaimable = |s: &State, id: SessionId, login: &Login| {
            s.prepared.contains_key(&id) && (login.user == caller.user || s.handles >= MAX_HANDLES)
        };

        // Other sessions' handles cannot make room in this one.
        let message = "too many prepared statements";
        state.check_quota(session_full, |_, _, _| false, message)?;
        state.check_quota(full, reclaimable, message)?;

        if let SessionId::Login(id) = caller.owner {
            if state
                .logins
                .get(&id)
                .is_none_or(|login: &Login| login.expires <= Instant::now())
            {
                return Err(unauthorized());
            }
        }

        let handle = Uuid::new_v4();
        state
            .prepared
            .entry(caller.owner)
            .or_insert_with(|| PreparedGroup {
                user: caller.user.clone(),
                statements: HashMap::new(),
            })
            .statements
            .insert(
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
        let id = Uuid::from_slice(handle).map_err(|_: uuid::Error| missing())?;
        let mut state = self.0.lock().unwrap();
        let stmt = state
            .prepared
            .get_mut(&caller.owner)
            .and_then(|g: &mut PreparedGroup| g.statements.get_mut(&id))
            .filter(|p: &&mut PreparedStatement| p.expires > Instant::now())
            .ok_or_else(missing)?;

        Ok(action(stmt))
    }

    pub fn close_statement(&self, caller: &FlightSqlSession, handle: &[u8]) -> Result<(), Status> {
        let id = Uuid::from_slice(handle).map_err(|_: uuid::Error| missing())?;
        let mut state = self.0.lock().unwrap();
        let group = state.prepared.get_mut(&caller.owner).ok_or_else(missing)?;
        let statement = group.statements.remove(&id).ok_or_else(missing)?;

        if group.statements.is_empty() {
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
        fn scram_verifiers(&self, _: &str) -> Vec<crate::ScramCredential> {
            self.0
                .lock()
                .unwrap()
                .clone()
                .into_iter()
                .map(crate::ScramCredential::from)
                .collect()
        }

        fn verify_password(&self, _: &str, password: &str) -> bool {
            self.0
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|v: &ScramVerifier| v.verify_password(password))
        }

        fn verify_token(&self, token: &str) -> Option<crate::TokenGrant> {
            (token == test_token() && self.0.lock().unwrap().is_some()).then(|| crate::TokenGrant {
                user: "reader".into(),
                read_only: false,
            })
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
    async fn login_quota_is_shared_by_user_and_recovered() {
        let credentials = Arc::new(Credentials(Mutex::new(Some(
            ScramVerifier::generate("password").unwrap(),
        ))));
        let auth = BasicAuthenticator::new(credentials).unwrap();
        let sessions = Arc::new(Sessions::default());
        let basic = |user: &str| {
            request(format!(
                "Basic {}",
                STANDARD.encode(format!("{user}:password"))
            ))
        };
        let connect = |mut request: Request<()>| {
            let connection = Arc::new(ConnectionSession::new(sessions.clone()));
            request.extensions_mut().insert(connection);
            request
        };
        let mut open = Vec::new();

        for _ in 0..MAX_LOGINS_PER_USER {
            let request = connect(basic("alice"));
            let login = sessions.login(&auth, &request).await.unwrap();
            open.push((request, login));
        }

        let alice = connect(basic("alice"));
        assert_eq!(
            sessions.login(&auth, &alice).await.unwrap_err().code(),
            Code::ResourceExhausted
        );
        sessions.login(&auth, &connect(basic("bob"))).await.unwrap();
        let caller = sessions
            .caller(Some(&auth), &request(format!("Bearer {}", open[0].1)))
            .unwrap();
        sessions.logout(&caller);
        sessions.login(&auth, &alice).await.unwrap();
        tokio::time::advance(LIFETIME).await;
        sessions.login(&auth, &alice).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_login_replaces_the_oldest_one_without_a_connection() {
        let credentials = Arc::new(Credentials(Mutex::new(Some(
            ScramVerifier::generate("password").unwrap(),
        ))));
        let auth = BasicAuthenticator::new(credentials).unwrap();
        let sessions = Arc::new(Sessions::default());
        let connect = |value: String| {
            let mut request = request(value);
            let connection = Arc::new(ConnectionSession::new(sessions.clone()));
            request.extensions_mut().insert(connection);
            request
        };
        let basic = |user: &str| {
            let credentials = STANDARD.encode(format!("{user}:password"));
            connect(format!("Basic {credentials}"))
        };
        let valid = |login: Uuid| {
            let bearer = request(format!("Bearer {login}"));
            sessions.caller(Some(&auth), &bearer).is_ok()
        };

        // The oldest login stays open. The next one is abandoned, but resumed
        // later on a new connection that also closes.
        let open = basic("alice");
        let first = sessions.login(&auth, &open).await.unwrap();
        let bob = sessions.login(&auth, &basic("bob")).await.unwrap();
        let mut abandoned = Vec::new();

        for _ in 1..MAX_LOGINS_PER_USER {
            tokio::time::advance(Duration::from_secs(1)).await;
            abandoned.push(sessions.login(&auth, &basic("alice")).await.unwrap());
        }

        tokio::time::advance(Duration::from_secs(1)).await;
        let resumed = connect(format!("Bearer {}", abandoned[0]));
        let caller = sessions.caller(Some(&auth), &resumed).unwrap();
        sessions
            .prepare(
                &caller,
                arneb_engine::ParameterTemplate::parse("SELECT 1").unwrap(),
                arrow::datatypes::Schema::empty().into(),
            )
            .unwrap();
        drop(resumed);
        tokio::time::advance(Duration::from_secs(1)).await;

        // Each login takes the place of the next least recently used one.
        for _ in 2..MAX_LOGINS_PER_USER {
            tokio::time::advance(Duration::from_secs(1)).await;
            sessions.login(&auth, &basic("alice")).await.unwrap();
        }

        assert_eq!(sessions.count(), 1);
        assert!(!valid(abandoned[1]));
        sessions.login(&auth, &basic("alice")).await.unwrap();
        assert_eq!(sessions.count(), 0, "its handles go with the login");
        assert!(!valid(abandoned[0]));
        assert!(valid(first), "a login with an open connection stays");
        assert!(valid(bob), "another user's login stays");
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_listener_replaces_any_users_abandoned_login() {
        let credentials = Arc::new(Credentials(Mutex::new(Some(
            ScramVerifier::generate("password").unwrap(),
        ))));
        let auth = BasicAuthenticator::new(credentials).unwrap();
        let sessions = Arc::new(Sessions::default());
        let mut open = Vec::new();
        let mut logins = Vec::new();

        for user in 0..MAX_LOGINS / MAX_LOGINS_PER_USER {
            for _ in 0..MAX_LOGINS_PER_USER {
                let credentials = STANDARD.encode(format!("user{user}:password"));
                let mut login = request(format!("Basic {credentials}"));
                let connection = Arc::new(ConnectionSession::new(sessions.clone()));
                login.extensions_mut().insert(connection);
                logins.push(sessions.login(&auth, &login).await.unwrap());
                open.push(login);
            }
        }

        let other = request(format!("Basic {}", STANDARD.encode("other:password")));
        assert_eq!(
            sessions.login(&auth, &other).await.unwrap_err().code(),
            Code::ResourceExhausted,
            "every session is in use"
        );

        // user0 leaves the login used last, which is still the only one free.
        drop(open.remove(MAX_LOGINS_PER_USER - 1));
        sessions.login(&auth, &other).await.unwrap();
        let bearer = request(format!("Bearer {}", logins[MAX_LOGINS_PER_USER - 1]));
        assert!(sessions.caller(Some(&auth), &bearer).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn handles_of_abandoned_logins_make_room() {
        let credentials = Arc::new(Credentials(Mutex::new(Some(
            ScramVerifier::generate("password").unwrap(),
        ))));
        let auth = BasicAuthenticator::new(credentials).unwrap();
        let sessions = Arc::new(Sessions::default());
        let basic = format!("Basic {}", STANDARD.encode("alice:password"));

        // Clients that each leave one full session of handles behind.
        for _ in 0..=MAX_HANDLES_PER_USER / MAX_PER_SESSION {
            let connection = Arc::new(ConnectionSession::new(sessions.clone()));
            let mut login = request(basic.clone());
            login.extensions_mut().insert(connection.clone());
            let id = sessions.login(&auth, &login).await.unwrap();
            let mut bearer = request(format!("Bearer {id}"));
            bearer.extensions_mut().insert(connection);
            let caller = sessions.caller(Some(&auth), &bearer).unwrap();
            let prepare = || {
                sessions.prepare(
                    &caller,
                    arneb_engine::ParameterTemplate::parse("SELECT 1").unwrap(),
                    arrow::datatypes::Schema::empty().into(),
                )
            };

            for _ in 0..MAX_PER_SESSION {
                prepare().unwrap();
            }

            let handles = sessions.count();
            assert_eq!(prepare().unwrap_err().code(), Code::ResourceExhausted);
            assert_eq!(sessions.count(), handles, "a full session reclaims nothing");
        }

        assert_eq!(sessions.count(), MAX_HANDLES_PER_USER);
    }

    #[tokio::test(start_paused = true)]
    async fn handle_quota_spans_authenticated_connections() {
        let sessions = Sessions::default();
        let client = |user: &str| FlightSqlSession {
            user: user.into(),
            anonymous: false,
            timeout: None,
            catalog: None,
            schema: None,
            revoked: watch::channel(()).1,
            owner: SessionId::Connection(Uuid::new_v4()),
        };
        let prepare = |caller: &FlightSqlSession| {
            sessions.prepare(
                caller,
                arneb_engine::ParameterTemplate::parse("SELECT 1").unwrap(),
                arrow::datatypes::Schema::empty().into(),
            )
        };
        let alice = client("alice");
        let first = prepare(&alice).unwrap();

        for _ in 1..MAX_HANDLES_PER_USER {
            prepare(&client("alice")).unwrap();
        }

        let other = client("alice");

        assert_eq!(prepare(&other).unwrap_err().code(), Code::ResourceExhausted);
        prepare(&client("bob")).unwrap();
        sessions.close_statement(&alice, first.as_bytes()).unwrap();
        prepare(&other).unwrap();
        tokio::time::advance(HANDLE_LIFETIME).await;
        prepare(&other).unwrap();
        assert_eq!(sessions.count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn handles_are_bounded_isolated_and_expire() {
        let sessions = Sessions::default();
        let client = || FlightSqlSession {
            user: "anonymous".into(),
            anonymous: true,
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

        let template = sessions
            .with_statement(&a, id.as_bytes(), |stmt: &mut PreparedStatement| {
                stmt.template.sql().clone()
            })
            .unwrap();

        assert_eq!(template.as_ref(), "SELECT 1");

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
                .with_statement(&a, id.as_bytes(), |_: &mut PreparedStatement| ())
                .unwrap_err()
                .code(),
            Code::NotFound
        );

        sessions.reap();
        assert_eq!(sessions.count(), 0);
    }
}
