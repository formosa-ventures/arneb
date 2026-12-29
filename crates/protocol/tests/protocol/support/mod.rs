//! Helpers shared by the integration tests: test certificates for the TLS
//! tests (a throwaway CA and a `localhost` / `127.0.0.1` leaf it signed,
//! written to a temp directory), the lock over the fallback counter, and
//! (in `server`) engine state, servers and clients for the end-to-end tests.

#![allow(dead_code)]

mod server;

// `tests/tls.rs` includes this module too and uses none of `server`.
#[allow(unused_imports)]
pub use server::*;

use std::path::PathBuf;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use rustls::{ClientConfig, RootCertStore};

/// A parameter sent in text format.
#[derive(Debug)]
pub struct TextParam(pub &'static str);

impl tokio_postgres::types::ToSql for TextParam {
    fn to_sql(
        &self,
        _ty: &tokio_postgres::types::Type,
        out: &mut tokio_postgres::types::private::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(_ty: &tokio_postgres::types::Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &tokio_postgres::types::Type) -> tokio_postgres::types::Format {
        tokio_postgres::types::Format::Text
    }

    tokio_postgres::types::to_sql_checked!();
}

/// The pg_catalog fallback counter is process-global and every test runs in
/// this one binary, in parallel. A test that reads the counter, or makes it
/// move on purpose, holds this lock for its whole body, so a test that
/// expects no fallback never counts another test's.
pub static FALLBACK_COUNTER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Check the error message returned over the simple query protocol.
pub async fn assert_query_error(client: &tokio_postgres::Client, sql: &str, expected: &str) {
    let err = client.simple_query(sql).await.unwrap_err();

    assert!(
        err.as_db_error().unwrap().message().contains(expected),
        "{sql}: {err:?}"
    );
}

pub struct TestPki {
    pub dir: PathBuf,
    pub ca_pem: String,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
}

impl TestPki {
    /// A fresh CA plus a leaf for `localhost` and `127.0.0.1`.
    pub fn new() -> Self {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "arneb test CA");
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);

        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let leaf =
            rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
                .unwrap()
                .signed_by(&leaf_key, &issuer)
                .unwrap();

        let dir = std::env::temp_dir().join(format!("arneb-pki-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cert_path = dir.join("server.crt");
        let key_path = dir.join("server.key");
        std::fs::write(&cert_path, leaf.pem()).unwrap();
        std::fs::write(&key_path, leaf_key.serialize_pem()).unwrap();
        Self {
            dir,
            ca_pem: ca_cert.pem(),
            cert_path,
            key_path,
        }
    }

    /// The CA certificate in DER form.
    pub fn ca_der(&self) -> CertificateDer<'static> {
        CertificateDer::from_pem_slice(self.ca_pem.as_bytes()).unwrap()
    }

    /// A rustls client config that trusts only this CA.
    pub fn client_config(&self) -> ClientConfig {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca_der()).unwrap();
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth()
    }
}
