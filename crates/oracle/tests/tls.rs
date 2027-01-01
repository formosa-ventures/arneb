//! `ssl_mode` against the Oracle fixture. Its image cannot make the wallet a
//! TLS listener needs, so the tests put one of their own in front of it, with
//! a certificate that is valid for 127.0.0.1 and not for localhost. Skipped
//! unless `ARNEB_TEST_ORACLE_URL` is set.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use arneb_catalog::CatalogProvider;
use arneb_oracle::{OracleCatalog, OracleConfig, SslMode};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::{self, pki_types::PrivatePkcs8KeyDer};
use tokio_rustls::TlsAcceptor;

async fn mount(config: &OracleConfig) -> Result<(), String> {
    let catalog = OracleCatalog::connect("ora", config.clone())
        .await
        .map_err(|e| e.to_string())?;
    let schemas = catalog.try_schema_names().await.unwrap();
    assert!(schemas.contains(&"tpch".to_string()));
    Ok(())
}

/// Starts a TLS listener in front of `target`. Returns its port and the CA.
async fn tls_listener(target: String) -> (u16, String) {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(vec![]).unwrap();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca_cert = ca.self_signed(&ca_key).unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".to_string()])
        .unwrap()
        .signed_by(&key, &Issuer::from_params(&ca, &ca_key))
        .unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (acceptor, target) = (acceptor.clone(), target.clone());
            tokio::spawn(async move {
                let mut client = acceptor.accept(client).await?;
                let mut server = TcpStream::connect(target).await?;
                tokio::io::copy_bidirectional(&mut client, &mut server).await
            });
        }
    });
    (port, ca_cert.pem())
}

#[tokio::test]
async fn verify_full_checks_the_issuer_and_the_name() {
    let mut config = require_oracle!();
    mount(&config).await.unwrap();
    let url = url::Url::parse(&config.connection_url).unwrap();
    let (port, ca) = tls_listener(format!("127.0.0.1:{}", url.port().unwrap())).await;
    let mut tls_url = url.clone();
    tls_url.set_port(Some(port)).unwrap();
    config.connection_url = tls_url.to_string();
    config.ssl_mode = SslMode::VerifyFull;

    // The system's trust store does not have the test's CA.
    let e = mount(&config).await.unwrap_err();
    assert!(e.contains("UnknownIssuer"), "{e}");

    let path = std::env::temp_dir().join(format!("arneb-oracle-ca-{}.pem", std::process::id()));
    std::fs::write(&path, ca).unwrap();
    config.ssl_root_cert = Some(PathBuf::from(&path));
    mount(&config).await.unwrap();

    config.connection_url = config.connection_url.replace("127.0.0.1", "localhost");
    let e = mount(&config).await.unwrap_err();
    assert!(e.contains("not valid for name"), "{e}");
    std::fs::remove_file(path).unwrap();

    // A listener without TLS.
    config.connection_url = url.to_string();
    config.ssl_root_cert = None;
    config.connect_timeout_secs = 3;
    mount(&config).await.unwrap_err();
}
