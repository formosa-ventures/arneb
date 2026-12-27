//! Shared credential verification and PostgreSQL wire authentication.
//!
//! pgwire supports two modes:
//!
//! - [`AuthMethod::None`] (default): every connection is accepted without a
//!   password challenge, matching the historical behavior.
//! - [`AuthMethod::ScramSha256`]: clients must complete a SCRAM-SHA-256
//!   exchange (RFC 5802 / RFC 7677), the same mechanism PostgreSQL uses for
//!   `password_encryption = scram-sha-256`. The server stores only
//!   PostgreSQL-compatible SCRAM verifiers
//!   (`SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>`), never the
//!   plaintext password, and the password itself never crosses the wire.
//!
//! pgwire reports authentication failures with severity
//! `FATAL` so the connection is closed; a wrong password or unknown user maps
//! to SQLSTATE `28P01` (`invalid_password`).

mod basic;

pub(crate) use basic::decode_basic;
pub use basic::{BasicAuthenticator, BasicVerdict, SlotError};

use std::collections::HashMap;
use std::fmt;
use std::fmt::Debug;
use std::num::NonZeroU32;
use std::str::FromStr;
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use aws_lc_rs::{constant_time, digest, hmac, pbkdf2};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use bytes::Bytes;
use futures::{Sink, SinkExt};
use pgwire::api::auth::{
    finish_authentication, save_startup_parameters_to_metadata, StartupHandler,
};
use pgwire::api::{ClientInfo, PgWireConnectionState, METADATA_USER};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::startup::Authentication;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

/// SASL mechanism name advertised to clients.
pub const SCRAM_SHA_256: &str = "SCRAM-SHA-256";

/// Iteration count used by [`ScramVerifier::generate`]; matches PostgreSQL's
/// default `scram_iterations`.
pub const DEFAULT_SCRAM_ITERATIONS: u32 = 4096;

const SALT_LEN: usize = 16;
const KEY_LEN: usize = 32;

/// Errors raised while building an authentication configuration.
#[derive(Debug, thiserror::Error)]
pub enum AuthConfigError {
    /// The stored verifier string is not a valid SCRAM-SHA-256 verifier.
    #[error("invalid SCRAM-SHA-256 verifier: {0}")]
    InvalidVerifier(String),
    /// The same user name was configured twice.
    #[error("duplicate user '{0}' in auth configuration")]
    DuplicateUser(String),
    /// A user entry has an empty name.
    #[error("user name must not be empty")]
    EmptyUserName,
    /// Password authentication was requested without any users.
    #[error("password authentication requires at least one user")]
    NoUsers,
    /// The system random number generator failed.
    #[error("failed to generate random bytes")]
    Random,
}

/// A PostgreSQL-compatible SCRAM-SHA-256 password verifier.
///
/// Textual form (identical to `pg_authid.rolpassword`):
/// `SCRAM-SHA-256$<iterations>:<base64 salt>$<base64 StoredKey>:<base64 ServerKey>`.
#[derive(Clone, PartialEq, Eq)]
pub struct ScramVerifier {
    iterations: u32,
    salt: Vec<u8>,
    stored_key: [u8; KEY_LEN],
    server_key: [u8; KEY_LEN],
}

impl Debug for ScramVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScramVerifier")
            .field("iterations", &self.iterations)
            .field("stored_key", &"<redacted>")
            .field("server_key", &"<redacted>")
            .finish()
    }
}

impl ScramVerifier {
    /// Derive a verifier from a plaintext password with an explicit salt and
    /// iteration count.
    pub fn from_password(password: &str, salt: &[u8], iterations: u32) -> Self {
        // SASLprep the password like PostgreSQL does; fall back to the raw
        // bytes when normalization fails (also PostgreSQL's behavior).
        let normalized = stringprep::saslprep(password)
            .map(|p| p.into_owned())
            .unwrap_or_else(|_| password.to_owned());
        let iterations = iterations.max(1);
        let mut salted = [0u8; KEY_LEN];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(iterations).expect("iterations clamped to >= 1"),
            salt,
            normalized.as_bytes(),
            &mut salted,
        );
        let client_key = hmac_sha256(&salted, b"Client Key");
        let stored_key = sha256(&client_key);
        let server_key = hmac_sha256(&salted, b"Server Key");
        Self {
            iterations,
            salt: salt.to_vec(),
            stored_key,
            server_key,
        }
    }

    /// Derive a verifier from a plaintext password using a fresh random salt
    /// and [`DEFAULT_SCRAM_ITERATIONS`].
    pub fn generate(password: &str) -> Result<Self, AuthConfigError> {
        Self::generate_with_iterations(password, DEFAULT_SCRAM_ITERATIONS)
    }

    /// Like [`ScramVerifier::generate`], with an explicit PBKDF2 iteration
    /// count. Clients pay this cost on every connection.
    pub fn generate_with_iterations(
        password: &str,
        iterations: u32,
    ) -> Result<Self, AuthConfigError> {
        let mut salt = [0u8; SALT_LEN];
        aws_lc_rs::rand::fill(&mut salt).map_err(|_| AuthConfigError::Random)?;
        Ok(Self::from_password(password, &salt, iterations))
    }

    /// PBKDF2 iteration count of this verifier.
    pub fn iterations(&self) -> u32 {
        self.iterations
    }

    /// Salt of this verifier.
    pub fn salt(&self) -> &[u8] {
        &self.salt
    }

    /// Check a client proof against this verifier (constant time).
    fn verify_client_proof(&self, auth_message: &[u8], client_proof: &[u8]) -> bool {
        if client_proof.len() != KEY_LEN {
            return false;
        }
        let client_signature = hmac_sha256(&self.stored_key, auth_message);
        let mut client_key = [0u8; KEY_LEN];
        for (i, b) in client_key.iter_mut().enumerate() {
            *b = client_proof[i] ^ client_signature[i];
        }
        constant_time::verify_slices_are_equal(&sha256(&client_key), &self.stored_key).is_ok()
    }

    /// Check a plaintext password (e.g. from HTTP Basic auth) against this
    /// verifier: SASLprep + PBKDF2 with the stored salt and iterations, then
    /// a constant-time StoredKey compare.
    pub fn verify_password(&self, password: &str) -> bool {
        let candidate = Self::from_password(password, &self.salt, self.iterations);
        constant_time::verify_slices_are_equal(&candidate.stored_key, &self.stored_key).is_ok()
    }

    fn server_signature(&self, auth_message: &[u8]) -> [u8; KEY_LEN] {
        hmac_sha256(&self.server_key, auth_message)
    }
}

impl fmt::Display for ScramVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{SCRAM_SHA_256}${}:{}${}:{}",
            self.iterations,
            STANDARD.encode(&self.salt),
            STANDARD.encode(self.stored_key),
            STANDARD.encode(self.server_key)
        )
    }
}

impl FromStr for ScramVerifier {
    type Err = AuthConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let invalid = |msg: &str| AuthConfigError::InvalidVerifier(msg.to_string());
        let mut parts = s.trim().splitn(3, '$');
        let (Some(method), Some(params), Some(keys)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid(
                "expected SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>",
            ));
        };
        if method != SCRAM_SHA_256 {
            return Err(invalid("must start with 'SCRAM-SHA-256$'"));
        }
        let (iterations, salt) = params
            .split_once(':')
            .ok_or_else(|| invalid("missing ':' between iterations and salt"))?;
        let iterations: u32 = iterations
            .parse()
            .ok()
            .filter(|i| *i > 0)
            .ok_or_else(|| invalid("iterations must be a positive integer"))?;
        let salt = STANDARD
            .decode(salt)
            .map_err(|_| invalid("salt is not valid base64"))?;
        if salt.is_empty() {
            return Err(invalid("salt must not be empty"));
        }
        let (stored_key, server_key) = keys
            .split_once(':')
            .ok_or_else(|| invalid("missing ':' between StoredKey and ServerKey"))?;
        let decode_key = |k: &str, name: &str| -> Result<[u8; KEY_LEN], AuthConfigError> {
            STANDARD
                .decode(k)
                .ok()
                .and_then(|v| <[u8; KEY_LEN]>::try_from(v).ok())
                .ok_or_else(|| invalid(&format!("{name} must be 32 bytes of base64")))
        };
        Ok(Self {
            iterations,
            salt,
            stored_key: decode_key(stored_key, "StoredKey")?,
            server_key: decode_key(server_key, "ServerKey")?,
        })
    }
}

/// What a live API token grants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenGrant {
    /// The user the token authenticates as.
    pub user: String,
    /// The token may read what its user may, and change nothing.
    pub read_only: bool,
}

/// A verifier of one of a user's credentials, for the SCRAM exchange.
#[derive(Debug, Clone)]
pub struct ScramCredential {
    /// The verifier of the password or token.
    pub verifier: ScramVerifier,
    /// Set for a read-only API token (see [`TokenGrant::read_only`]).
    pub read_only: bool,
}

impl From<ScramVerifier> for ScramCredential {
    /// A credential with all of its user's rights.
    fn from(verifier: ScramVerifier) -> Self {
        Self {
            verifier,
            read_only: false,
        }
    }
}

/// Marks a pgwire connection that authenticated with a read-only API token,
/// in its session extensions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadOnlyConnection;

/// Where password authentication looks up users and API tokens.
///
/// Implemented by [`UserCredentials`] (the static `[[auth.users]]` list, no
/// tokens) and by the coordinator's state store (users plus API tokens).
/// Implementations must not log passwords or tokens.
pub trait CredentialSource: Send + Sync + std::fmt::Debug {
    /// Verifiers for `user` — the password first, then each live token — all
    /// sharing one salt and iteration count. Empty when the user is unknown.
    fn scram_verifiers(&self, user: &str) -> Vec<ScramCredential>;

    /// Current password verifier for session validation, excluding API tokens.
    fn password_verifier(&self, user: &str) -> Option<ScramVerifier> {
        self.scram_verifiers(user)
            .into_iter()
            .next()
            .map(|c: ScramCredential| c.verifier)
    }
    /// HTTP Basic: the user's password, or one of the user's live API tokens.
    ///
    /// A [token-shaped](is_token_shaped) password is checked only as a token
    /// (a SHA-256 compare, no PBKDF2). Any other password costs one PBKDF2
    /// derivation, against a decoy verifier when the user is unknown.
    fn verify_password(&self, user: &str, password: &str) -> bool;
    /// Bearer: what this live token grants.
    fn verify_token(&self, token: &str) -> Option<TokenGrant>;
    /// Number of users, for the startup log.
    fn user_count(&self) -> usize;
}

/// The set of users allowed to connect under password authentication.
pub struct UserCredentials {
    users: HashMap<String, ScramVerifier>,
}

impl Debug for UserCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<&String> = self.users.keys().collect();
        names.sort();
        f.debug_struct("UserCredentials")
            .field("users", &names)
            .finish()
    }
}

impl UserCredentials {
    /// Build a credential store from `(user name, verifier)` pairs.
    ///
    /// Fails on an empty list, an empty user name, or a duplicate user name.
    pub fn new(
        users: impl IntoIterator<Item = (String, ScramVerifier)>,
    ) -> Result<Self, AuthConfigError> {
        let mut map = HashMap::new();
        for (name, verifier) in users {
            if name.is_empty() {
                return Err(AuthConfigError::EmptyUserName);
            }
            if map.insert(name.clone(), verifier).is_some() {
                return Err(AuthConfigError::DuplicateUser(name));
            }
        }
        if map.is_empty() {
            return Err(AuthConfigError::NoUsers);
        }
        Ok(Self { users: map })
    }

    /// Number of configured users.
    pub fn len(&self) -> usize {
        self.users.len()
    }

    /// Whether no users are configured (never true for a constructed store).
    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    /// Check `user` / `password` (HTTP Basic auth). An unknown user runs the
    /// same PBKDF2 against a decoy verifier, so timing does not reveal which
    /// users exist.
    pub fn verify_password(&self, user: &str, password: &str) -> bool {
        let (verifier, known) = self.lookup(user);
        let ok = verifier.verify_password(password);
        ok && known
    }

    /// Verifier for `user`, or a deterministic decoy verifier (and `false`)
    /// when the user does not exist.
    fn lookup(&self, user: &str) -> (ScramVerifier, bool) {
        match self.users.get(user) {
            Some(v) => (v.clone(), true),
            None => (decoy_verifier(user), false),
        }
    }
}

impl CredentialSource for UserCredentials {
    fn scram_verifiers(&self, user: &str) -> Vec<ScramCredential> {
        self.users
            .get(user)
            .cloned()
            .map(ScramCredential::from)
            .into_iter()
            .collect()
    }

    /// Config users have no API tokens, so a token-shaped password is
    /// refused without running PBKDF2.
    fn verify_password(&self, user: &str, password: &str) -> bool {
        if is_token_shaped(password) {
            return false;
        }
        UserCredentials::verify_password(self, user, password)
    }

    fn verify_token(&self, _token: &str) -> Option<TokenGrant> {
        None
    }

    fn user_count(&self) -> usize {
        self.len()
    }
}

/// The one per-process secret behind every decoy verifier (pgwire, Trino and
/// Web Basic, config users and the state store alike); stable for the
/// process so a probed user always gets the same fake salt on every path.
/// The process-wide decoy secret, set by [`init_decoy_secret`].
static DECOY_SECRET: OnceLock<[u8; KEY_LEN]> = OnceLock::new();

/// The decoy secret, created on first use when [`init_decoy_secret`] was
/// not called (a path without password auth, or a test); that lazy
/// creation is the only one that can panic on a failing RNG.
fn decoy_secret() -> &'static [u8; KEY_LEN] {
    DECOY_SECRET.get_or_init(|| {
        let mut secret = [0u8; KEY_LEN];
        aws_lc_rs::rand::fill(&mut secret).expect("system random number generator failed");
        secret
    })
}

/// Creates the process-wide decoy secret now. Call once at startup when
/// password auth is on so a failing system RNG fails startup with
/// [`AuthConfigError::Random`] instead of panicking on the first login
/// attempt for an unknown user. Idempotent; it fills the RNG once and
/// never panics.
pub fn init_decoy_secret() -> Result<(), AuthConfigError> {
    if DECOY_SECRET.get().is_some() {
        return Ok(());
    }
    let mut secret = [0u8; KEY_LEN];
    aws_lc_rs::rand::fill(&mut secret).map_err(|_| AuthConfigError::Random)?;
    // A concurrent first use may have set it meanwhile: either value is
    // a fresh random secret, and every reader sees the one that won.
    let _ = DECOY_SECRET.set(secret);
    Ok(())
}

/// Deterministic fake verifier for a user that does not exist, derived from
/// the process-wide decoy secret. Verifying against it costs the same PBKDF2
/// as a real user and never succeeds, so timing and salts do not reveal
/// which users exist, and every credential source and protocol hands the
/// same unknown user the same fake salt.
pub fn decoy_verifier(user: &str) -> ScramVerifier {
    let secret = decoy_secret();
    let salt = hmac_sha256(secret, user.as_bytes());
    let keys = hmac_sha256(secret, &salt);
    ScramVerifier {
        iterations: DEFAULT_SCRAM_ITERATIONS,
        salt: salt[..SALT_LEN].to_vec(),
        stored_key: keys,
        server_key: keys,
    }
}

/// Whether `id` has the shape of an API token id: 16 lowercase hex
/// characters (the middle segment of a token).
pub fn is_token_id(id: &str) -> bool {
    id.len() == 16 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `s` has the exact shape of an Arneb API token:
/// `arneb_<16 lowercase hex>_<43 base64url characters, no padding>`.
/// Session tokens (`arneb_s_...`) deliberately do not match.
pub fn is_token_shaped(s: &str) -> bool {
    let Some(rest) = s.strip_prefix("arneb_") else {
        return false;
    };
    let Some((id, secret)) = rest.split_once('_') else {
        return false;
    };
    is_token_id(id)
        && secret.len() == 43
        && secret
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// How clients authenticate on the pgwire port.
#[derive(Debug, Clone, Default)]
pub enum AuthMethod {
    /// Accept every connection without a password (default).
    #[default]
    None,
    /// Require SCRAM-SHA-256 password authentication against these users
    /// (and their API tokens, if the source has any).
    ScramSha256(Arc<dyn CredentialSource>),
}

impl AuthMethod {
    /// Short name of the mode for logging.
    pub fn name(&self) -> &'static str {
        match self {
            AuthMethod::None => "none",
            AuthMethod::ScramSha256(_) => "password (scram-sha-256)",
        }
    }
}

// ---------------------------------------------------------------------------
// SCRAM exchange
// ---------------------------------------------------------------------------

/// State kept between the client-first and client-final messages.
#[derive(Debug)]
struct ScramExchange {
    user: String,
    known_user: bool,
    /// The user's verifiers (password first, then live tokens), all with
    /// the salt and iterations sent in server-first; a single decoy for an
    /// unknown user.
    verifiers: Vec<ScramCredential>,
    gs2_header: String,
    client_first_bare: String,
    server_first: String,
    nonce: String,
}

#[derive(Debug)]
enum ScramState {
    /// Waiting for the StartupMessage.
    Start,
    /// AuthenticationSASL sent; waiting for SASLInitialResponse.
    AwaitingClientFirst,
    /// SASLContinue sent; waiting for SASLResponse.
    AwaitingClientFinal(Box<ScramExchange>),
    /// Exchange completed or aborted.
    Done,
}

/// A `FATAL` error with SQLSTATE `code`; it ends the connection.
fn fatal(code: &str, msg: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "FATAL".to_owned(),
        code.to_owned(),
        msg.into(),
    )))
}

fn protocol_violation(msg: impl Into<String>) -> PgWireError {
    fatal("08P01", msg)
}

/// Force any error raised during authentication to `FATAL`. pgwire moves a
/// connection to `ReadyForQuery` after a non-fatal error, which during the
/// startup phase would skip authentication entirely.
fn ensure_fatal(err: PgWireError) -> PgWireError {
    let mut info: ErrorInfo = err.into();
    if !info.is_fatal() {
        info.severity = "FATAL".to_owned();
    }
    PgWireError::UserError(Box::new(info))
}

/// Parse a SASLInitialResponse payload (`gs2-header client-first-message-bare`).
///
/// Returns `(gs2_header, client_first_bare, client_nonce)`.
fn parse_client_first(data: &[u8]) -> PgWireResult<(String, String, String)> {
    let msg = std::str::from_utf8(data)
        .map_err(|_| protocol_violation("malformed SCRAM message: not valid UTF-8"))?;
    let mut parts = msg.splitn(3, ',');
    let (Some(cbind), Some(authzid), Some(bare)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(protocol_violation("malformed SCRAM client-first-message"));
    };
    match cbind {
        // "n": client does not support channel binding; "y": client supports
        // it but believes the server does not (we never advertise -PLUS).
        "n" | "y" => {}
        _ if cbind.starts_with("p=") => {
            return Err(protocol_violation(
                "SCRAM channel binding is not supported by this server",
            ))
        }
        _ => return Err(protocol_violation("malformed SCRAM gs2 header")),
    }
    if !authzid.is_empty() {
        return Err(protocol_violation(
            "SCRAM authorization identity is not supported",
        ));
    }
    let mut attrs = bare.split(',');
    // The user name inside the SCRAM message is ignored (like PostgreSQL);
    // the StartupMessage `user` parameter is authoritative.
    match attrs.next() {
        Some(a) if a.starts_with("n=") => {}
        _ => return Err(protocol_violation("malformed SCRAM client-first-message")),
    }
    let nonce = match attrs.next() {
        Some(a) if a.len() > 2 && a.starts_with("r=") => &a[2..],
        _ => return Err(protocol_violation("SCRAM client nonce missing")),
    };
    if !nonce
        .bytes()
        .all(|b| (0x21..=0x7e).contains(&b) && b != b',')
    {
        return Err(protocol_violation("SCRAM client nonce is not printable"));
    }
    Ok((
        format!("{cbind},{authzid},"),
        bare.to_owned(),
        nonce.to_owned(),
    ))
}

/// Parse a client-final-message. Returns `(without_proof, proof bytes)`.
fn parse_client_final(data: &[u8], exchange: &ScramExchange) -> PgWireResult<(String, Vec<u8>)> {
    let msg = std::str::from_utf8(data)
        .map_err(|_| protocol_violation("malformed SCRAM message: not valid UTF-8"))?;
    let (without_proof, proof) = msg
        .rsplit_once(",p=")
        .ok_or_else(|| protocol_violation("SCRAM client proof missing"))?;
    let mut attrs = without_proof.split(',');
    let channel_binding = attrs
        .next()
        .and_then(|a| a.strip_prefix("c="))
        .ok_or_else(|| protocol_violation("SCRAM channel binding attribute missing"))?;
    if channel_binding != STANDARD.encode(exchange.gs2_header.as_bytes()) {
        return Err(protocol_violation("SCRAM channel binding check failed"));
    }
    let nonce = attrs
        .next()
        .and_then(|a| a.strip_prefix("r="))
        .ok_or_else(|| protocol_violation("SCRAM nonce attribute missing"))?;
    if nonce != exchange.nonce {
        return Err(protocol_violation("SCRAM nonce mismatch"));
    }
    let proof = STANDARD
        .decode(proof)
        .map_err(|_| protocol_violation("SCRAM client proof is not valid base64"))?;
    Ok((without_proof.to_owned(), proof))
}

/// Per-connection startup handler that enforces the configured
/// [`AuthMethod`]. A fresh instance is created for every connection.
pub(crate) struct AuthStartupHandler {
    method: AuthMethod,
    tls_required: bool,
    state: Mutex<ScramState>,
    backend_keys: Arc<crate::cancel::BackendKeys>,
}

impl AuthStartupHandler {
    pub(crate) fn new(
        method: AuthMethod,
        tls_required: bool,
        backend_keys: Arc<crate::cancel::BackendKeys>,
    ) -> Self {
        Self {
            method,
            tls_required,
            state: Mutex::new(ScramState::Start),
            backend_keys,
        }
    }

    fn take_state(&self) -> ScramState {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::replace(&mut *guard, ScramState::Done)
    }

    fn set_state(&self, state: ScramState) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = state;
    }

    async fn scram_step<C>(
        &self,
        creds: &dyn CredentialSource,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match (self.take_state(), message) {
            (ScramState::Start, PgWireFrontendMessage::Startup(ref startup)) => {
                save_startup_parameters_to_metadata(client, startup);
                if client.metadata().get(METADATA_USER).is_none() {
                    return Err(PgWireError::UserNameRequired);
                }
                client.set_state(PgWireConnectionState::AuthenticationInProgress);
                client
                    .send(PgWireBackendMessage::Authentication(Authentication::SASL(
                        vec![SCRAM_SHA_256.to_owned()],
                    )))
                    .await?;
                self.set_state(ScramState::AwaitingClientFirst);
                Ok(())
            }
            (
                ScramState::AwaitingClientFirst,
                PgWireFrontendMessage::PasswordMessageFamily(msg),
            ) => {
                let initial = msg.into_sasl_initial_response()?;
                if initial.auth_method != SCRAM_SHA_256 {
                    return Err(protocol_violation(format!(
                        "unsupported SASL mechanism \"{}\"",
                        initial.auth_method
                    )));
                }
                let data = initial
                    .data
                    .ok_or_else(|| protocol_violation("empty SCRAM client-first-message"))?;
                let (gs2_header, client_first_bare, client_nonce) = parse_client_first(&data)?;

                let user = client
                    .metadata()
                    .get(METADATA_USER)
                    .cloned()
                    .ok_or(PgWireError::UserNameRequired)?;
                let mut verifiers = creds.scram_verifiers(&user);
                let known_user = !verifiers.is_empty();
                if !known_user {
                    verifiers.push(decoy_verifier(&user).into());
                }
                let first = &verifiers[0].verifier;

                let mut server_nonce = [0u8; 18];
                aws_lc_rs::rand::fill(&mut server_nonce)
                    .map_err(|_| protocol_violation("failed to generate SCRAM nonce"))?;
                let nonce = format!("{client_nonce}{}", STANDARD.encode(server_nonce));
                let server_first = format!(
                    "r={nonce},s={},i={}",
                    STANDARD.encode(&first.salt),
                    first.iterations
                );
                client
                    .send(PgWireBackendMessage::Authentication(
                        Authentication::SASLContinue(Bytes::from(server_first.clone())),
                    ))
                    .await?;
                self.set_state(ScramState::AwaitingClientFinal(Box::new(ScramExchange {
                    user,
                    known_user,
                    verifiers,
                    gs2_header,
                    client_first_bare,
                    server_first,
                    nonce,
                })));
                Ok(())
            }
            (
                ScramState::AwaitingClientFinal(exchange),
                PgWireFrontendMessage::PasswordMessageFamily(msg),
            ) => {
                let response = msg.into_sasl_response()?;
                let (without_proof, proof) = parse_client_final(&response.data, &exchange)?;
                let auth_message = format!(
                    "{},{},{}",
                    exchange.client_first_bare, exchange.server_first, without_proof
                );
                // Check every verifier (no early exit) and remember the first
                // that matched: it signs server-final, proving to the client
                // that the server knows the credential the client used.
                let mut matched = None;
                for (i, v) in exchange.verifiers.iter().enumerate() {
                    if v.verifier
                        .verify_client_proof(auth_message.as_bytes(), &proof)
                        && matched.is_none()
                    {
                        matched = Some(i);
                    }
                }
                let matched = matched.filter(|_| exchange.known_user);
                let Some(matched) = matched else {
                    tracing::warn!(
                        user = %exchange.user,
                        peer = %client.socket_addr(),
                        "pgwire password authentication failed"
                    );
                    return Err(fatal(
                        "28P01",
                        format!(
                            "password authentication failed for user \"{}\"",
                            exchange.user
                        ),
                    ));
                };
                let credential = &exchange.verifiers[matched];
                if credential.read_only {
                    client.session_extensions().insert(ReadOnlyConnection);
                }
                let signature = credential
                    .verifier
                    .server_signature(auth_message.as_bytes());
                let server_final = format!("v={}", STANDARD.encode(signature));
                client
                    .send(PgWireBackendMessage::Authentication(
                        Authentication::SASLFinal(Bytes::from(server_final)),
                    ))
                    .await?;
                tracing::debug!(
                    user = %exchange.user,
                    peer = %client.socket_addr(),
                    "pgwire client authenticated"
                );
                self.backend_keys.assign(client);
                finish_authentication(client, &crate::metadata::server_parameters()).await
            }
            (_, _) => Err(protocol_violation(
                "unexpected message during authentication",
            )),
        }
    }
}

#[async_trait]
impl StartupHandler for AuthStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // Transport check first: `[tls] pgwire = "required"` applies in every
        // auth mode, before any SASL exchange starts. A plaintext
        // CancelRequest never reaches this handler, and needs no check:
        // pgwire hands it to the cancel handler, which stops the statement
        // only when the request carries that connection's random backend
        // key (`crate::cancel`), and closes the connection.
        if self.tls_required
            && matches!(message, PgWireFrontendMessage::Startup(_))
            && !client.is_secure()
        {
            tracing::debug!(
                peer = %client.socket_addr(),
                "pgwire plaintext connection rejected (tls required)"
            );
            // `FATAL 28000`, the code PostgreSQL uses when `hostssl`
            // rejects a plaintext connection.
            return Err(fatal("28000", "SSL connection is required"));
        }
        match &self.method {
            AuthMethod::None => {
                if let PgWireFrontendMessage::Startup(ref startup) = message {
                    save_startup_parameters_to_metadata(client, startup);
                    self.backend_keys.assign(client);
                    finish_authentication(client, &crate::metadata::server_parameters()).await?;
                }
                Ok(())
            }
            AuthMethod::ScramSha256(creds) => self
                .scram_step(creds.as_ref(), client, message)
                .await
                .map_err(ensure_fatal),
        }
    }
}

/// SHA-256 of `data`. The one implementation shared with `arneb-state`
/// (API token secrets) and the web session store.
pub fn sha256(data: &[u8]) -> [u8; KEY_LEN] {
    let d = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; KEY_LEN];
    out.copy_from_slice(d.as_ref());
    out
}

pub(crate) fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; KEY_LEN] {
    let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data);
    let mut out = [0u8; KEY_LEN];
    out.copy_from_slice(tag.as_ref());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_shape_accepts_only_the_documented_form() {
        let id = "0123456789abcdef";
        let secret = "A".repeat(43);
        assert!(is_token_shaped(&format!("arneb_{id}_{secret}")));
        let mixed = "aZ09-_".repeat(7) + "a"; // 43 chars incl. '-' and '_'
        assert_eq!(mixed.len(), 43);
        // '_' inside the secret is fine: only the first '_' splits the id.
        assert!(is_token_shaped(&format!("arneb_{id}_{mixed}")));

        assert!(!is_token_shaped(&format!("other_{id}_{secret}")));
        assert!(!is_token_shaped(&format!("arneb_{}_{secret}", &id[..15])));
        assert!(!is_token_shaped(&format!("arneb_{id}0_{secret}")));
        assert!(!is_token_shaped(&format!(
            "arneb_{}_{secret}",
            id.to_uppercase()
        )));
        assert!(!is_token_shaped(&format!(
            "arneb_0123456789abcdeg_{secret}"
        )));
        assert!(!is_token_shaped(&format!("arneb_{id}_{}", &secret[..42])));
        assert!(!is_token_shaped(&format!("arneb_{id}_{secret}A")));
        assert!(!is_token_shaped(&format!("arneb_{id}_{}=", &secret[..42])));
        assert!(!is_token_shaped(&format!("arneb_{id}_{secret}_extra")));
        assert!(!is_token_shaped(&format!("arneb_{id}_{}+", &secret[..42])));
        assert!(!is_token_shaped(&format!("arneb_s_{secret}")));
        assert!(!is_token_shaped(""));
        assert!(!is_token_shaped("arneb_"));
    }

    #[test]
    fn verify_password_checks_the_stored_key() {
        let alice = ScramVerifier::generate("alice-pw").unwrap();
        assert!(alice.verify_password("alice-pw"));
        assert!(!alice.verify_password("alice-PW"));
        assert!(!alice.verify_password(""));

        // A verifier produced by postgres-protocol (rust-postgres' ALTER ROLE
        // ... PASSWORD implementation) verifies too.
        let bob: ScramVerifier = postgres_protocol::password::scram_sha_256(b"bob-pw")
            .parse()
            .unwrap();
        assert!(bob.verify_password("bob-pw"));
        assert!(!bob.verify_password("alice-pw"));

        let creds =
            UserCredentials::new(vec![("alice".to_owned(), alice), ("bob".to_owned(), bob)])
                .unwrap();
        assert!(creds.verify_password("alice", "alice-pw"));
        assert!(!creds.verify_password("alice", "bob-pw"));
        assert!(!creds.verify_password("mallory", "alice-pw"));
        assert!(!creds.verify_password("mallory", ""));
    }

    /// Client side of SCRAM-SHA-256, used to drive the verifier in tests.
    fn client_proof(password: &str, salt: &[u8], iterations: u32, auth_message: &str) -> Vec<u8> {
        let mut salted = [0u8; KEY_LEN];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(iterations).unwrap(),
            salt,
            password.as_bytes(),
            &mut salted,
        );
        let client_key = hmac_sha256(&salted, b"Client Key");
        let stored_key = sha256(&client_key);
        let signature = hmac_sha256(&stored_key, auth_message.as_bytes());
        client_key
            .iter()
            .zip(signature.iter())
            .map(|(a, b)| a ^ b)
            .collect()
    }

    #[test]
    fn rfc7677_test_vector() {
        // RFC 7677 section 3: user "user", password "pencil".
        let salt = STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let verifier = ScramVerifier::from_password("pencil", &salt, 4096);
        let auth_message = "n=user,r=rOprNGfwEbeRWgbNEkqO,\
            r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
            s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,\
            c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let proof = STANDARD
            .decode("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
            .unwrap();
        assert!(verifier.verify_client_proof(auth_message.as_bytes(), &proof));
        assert_eq!(
            STANDARD.encode(verifier.server_signature(auth_message.as_bytes())),
            "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }

    #[test]
    fn verifier_round_trips_through_text() {
        let v = ScramVerifier::generate("s3cret").unwrap();
        let text = v.to_string();
        assert!(text.starts_with("SCRAM-SHA-256$4096:"));
        let parsed: ScramVerifier = text.parse().unwrap();
        assert_eq!(parsed, v);
    }

    #[test]
    fn generate_with_iterations_keeps_the_count() {
        let v = ScramVerifier::generate_with_iterations("s3cret", 100_000).unwrap();
        let text = v.to_string();
        assert!(text.starts_with("SCRAM-SHA-256$100000:"));
        let parsed: ScramVerifier = text.parse().unwrap();
        assert_eq!(parsed.iterations(), 100_000);
        assert_eq!(parsed, v);
    }

    #[test]
    fn correct_password_verifies_and_wrong_password_fails() {
        let salt = b"0123456789abcdef";
        let v = ScramVerifier::from_password("hunter2", salt, 4096);
        let auth = "n=,r=abc,r=abcdef,s=MDEyMzQ1Njc4OWFiY2RlZg==,i=4096,c=biws,r=abcdef";
        let good = client_proof("hunter2", salt, 4096, auth);
        let bad = client_proof("hunter3", salt, 4096, auth);
        assert!(v.verify_client_proof(auth.as_bytes(), &good));
        assert!(!v.verify_client_proof(auth.as_bytes(), &bad));
        assert!(!v.verify_client_proof(auth.as_bytes(), &good[..31]));
    }

    #[test]
    fn rejects_malformed_verifiers() {
        for bad in [
            "",
            "md5abcdef",
            "SCRAM-SHA-256$4096:c2FsdA==",
            "SCRAM-SHA-256$0:c2FsdA==$AAAA:BBBB",
            "SCRAM-SHA-256$4096:!!!$AAAA:BBBB",
            "SCRAM-SHA-256$4096:c2FsdA==$AAAA:BBBB",
            "SCRAM-SHA-1$4096:c2FsdA==$AAAA:BBBB",
        ] {
            assert!(
                bad.parse::<ScramVerifier>().is_err(),
                "expected '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn credentials_reject_duplicates_and_empty() {
        let v = ScramVerifier::generate("x").unwrap();
        assert!(matches!(
            UserCredentials::new(Vec::new()),
            Err(AuthConfigError::NoUsers)
        ));
        assert!(matches!(
            UserCredentials::new(vec![(String::new(), v.clone())]),
            Err(AuthConfigError::EmptyUserName)
        ));
        assert!(matches!(
            UserCredentials::new(vec![("a".into(), v.clone()), ("a".into(), v)]),
            Err(AuthConfigError::DuplicateUser(u)) if u == "a"
        ));
    }

    /// `init_decoy_secret` is idempotent and keeps whatever secret is in
    /// use: decoys made before and after it are the same.
    #[test]
    fn init_decoy_secret_is_idempotent_and_keeps_the_secret() {
        init_decoy_secret().unwrap();
        let before = decoy_verifier("mallory");
        init_decoy_secret().unwrap();
        assert_eq!(decoy_verifier("mallory").salt, before.salt);
        assert_eq!(decoy_secret(), DECOY_SECRET.get().unwrap());
    }

    #[test]
    fn unknown_user_gets_stable_decoy_salt() {
        let creds = UserCredentials::new(vec![(
            "alice".into(),
            ScramVerifier::generate("pw").unwrap(),
        )])
        .unwrap();
        let (real, known) = creds.lookup("alice");
        assert!(known);
        assert_eq!(real.iterations(), DEFAULT_SCRAM_ITERATIONS);
        let (d1, k1) = creds.lookup("mallory");
        let (d2, _) = creds.lookup("mallory");
        assert!(!k1);
        assert_eq!(d1.salt, d2.salt, "decoy salt must be stable per user");
        assert_ne!(d1.salt, creds.lookup("eve").0.salt);
    }

    #[test]
    fn client_first_parsing() {
        let (gs2, bare, nonce) = parse_client_first(b"n,,n=,r=abcDEF123").unwrap();
        assert_eq!(gs2, "n,,");
        assert_eq!(bare, "n=,r=abcDEF123");
        assert_eq!(nonce, "abcDEF123");
        assert!(parse_client_first(b"y,,n=u,r=xyz").is_ok());
        assert!(parse_client_first(b"p=tls-server-end-point,,n=u,r=xyz").is_err());
        assert!(parse_client_first(b"n,a=admin,n=u,r=xyz").is_err());
        assert!(parse_client_first(b"n,,n=u").is_err());
        assert!(parse_client_first(b"garbage").is_err());
    }

    #[test]
    fn auth_errors_are_fatal() {
        let info = ErrorInfo::from(fatal("28P01", "password authentication failed"));
        assert!(info.is_fatal());
        assert_eq!(info.code, "28P01");
        // A non-fatal pgwire error must be promoted so the connection closes.
        let promoted = ErrorInfo::from(ensure_fatal(PgWireError::InvalidSASLState));
        assert!(promoted.is_fatal());
    }
}
