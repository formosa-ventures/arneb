pub mod agent;
pub mod auth;
mod cancel;
mod client_tags;
mod encoding;
mod error;
pub mod flight_sql;
mod handler;
mod metadata;
mod parameter_literal;
mod pg_catalog;
mod recursion_depth;
mod server;
mod session;
mod statement;
#[cfg(test)]
mod test_support;
mod timeout;
pub mod tls;
pub mod trino;

pub use auth::{
    decoy_verifier, init_decoy_secret, is_token_id, is_token_shaped, sha256, AuthConfigError,
    AuthMethod, BasicAuthenticator, BasicVerdict, CredentialSource, ScramCredential, ScramVerifier,
    SlotError, TokenGrant, UserCredentials,
};
pub use server::{ProtocolConfig, ProtocolServer};
pub use tls::{PgwireTls, PgwireTlsMode, ServerTls, TlsConfigError};
pub use trino::{TrinoConfig, TrinoServer};

// Re-export the distributed executor trait for server crate to implement
pub use handler::{BatchSink, DistributedExecutor};

// Re-export for integration testing
#[doc(hidden)]
pub mod __private {
    pub use crate::cancel::BackendKeys;
    pub use crate::handler::{execute_query, HandlerFactory};
}
