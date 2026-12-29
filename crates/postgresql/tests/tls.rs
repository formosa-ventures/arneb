//! `ssl_mode` against the PostgreSQL fixture, whose certificate
//! (docker/postgres/init/02-tls.sh) is valid for 127.0.0.1 and not for
//! localhost. Skipped unless `ARNEB_TEST_POSTGRES_URL` is set.

use std::path::PathBuf;

use arneb_catalog::CatalogProvider;
use arneb_postgresql::{PostgresCatalog, PostgresConfig, SslMode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn config() -> Option<PostgresConfig> {
    let url = std::env::var("ARNEB_TEST_POSTGRES_URL").ok();
    if url.is_none() {
        eprintln!("ARNEB_TEST_POSTGRES_URL not set; skipping");
    }
    let driver: tokio_postgres::Config = url?.parse().unwrap();
    let mut config = PostgresConfig::new(format!(
        "postgresql://127.0.0.1:{}/{}",
        driver.get_ports()[0],
        driver.get_dbname().unwrap()
    ));
    config.user = driver.get_user().map(String::from);
    config.password = driver
        .get_password()
        .map(|p| String::from_utf8(p.to_vec()).unwrap());
    Some(config)
}

/// Mounts the catalog and lists its schemas: whether it is encrypted, or
/// the error.
async fn mount(config: &PostgresConfig) -> Result<Option<bool>, String> {
    let catalog = PostgresCatalog::connect("pg", config.clone())
        .await
        .map_err(|e| e.to_string())?;
    let schemas = catalog.try_schema_names().await.unwrap();
    assert!(schemas.contains(&"tpch".to_string()));
    Ok(catalog.encrypted())
}

/// The fixture's CA certificate, read over SQL into a file.
async fn fixture_ca(config: &PostgresConfig, name: &str) -> PathBuf {
    let url = config.connection_url.replace(
        "://",
        &format!(
            "://{}:{}@",
            config.user.as_ref().unwrap(),
            config.password.as_ref().unwrap()
        ),
    );
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let pem: String = client
        .query_one("SELECT pg_read_file('ca.crt')", &[])
        .await
        .expect("a pg-data volume from before the TLS fixture has to be recreated")
        .get(0);
    let path = std::env::temp_dir().join(format!("arneb-pg-{name}-{}.pem", std::process::id()));
    std::fs::write(&path, pem).unwrap();
    path
}

#[tokio::test]
async fn connections_are_encrypted_unless_disabled() {
    let Some(mut config) = config() else { return };
    assert_eq!(mount(&config).await, Ok(Some(true)), "the default");
    config.ssl_mode = Some(SslMode::Require);
    assert_eq!(mount(&config).await, Ok(Some(true)));
    config.ssl_mode = Some(SslMode::Disable);
    assert_eq!(mount(&config).await, Ok(Some(false)));
    // The URL's parameter works too, and the field wins over it.
    config.ssl_mode = None;
    config.connection_url += "?sslmode=disable";
    assert_eq!(mount(&config).await, Ok(Some(false)));
    config.ssl_mode = Some(SslMode::Require);
    assert_eq!(mount(&config).await, Ok(Some(true)));
}

#[tokio::test]
async fn direct_negotiation_is_accepted() {
    let Some(mut config) = config() else { return };
    config.connection_url += "?sslmode=require&sslnegotiation=direct";
    assert_eq!(mount(&config).await, Ok(Some(true)));
}

#[tokio::test]
async fn verifying_modes_check_the_issuer_and_the_name() {
    let Some(mut config) = config() else { return };
    let ca = fixture_ca(&config, "ca").await;
    // `localhost` as the name, whatever it resolves to.
    let mut other_name = config.clone();
    other_name.connection_url =
        other_name.connection_url.replace("127.0.0.1", "localhost") + "?hostaddr=127.0.0.1";

    for mode in [SslMode::VerifyCa, SslMode::VerifyFull] {
        config.ssl_mode = Some(mode);
        // The system's trust store does not have the fixture's CA.
        config.ssl_root_cert = None;
        assert!(mount(&config).await.is_err(), "{mode}");
        config.ssl_root_cert = Some(ca.clone());
        assert_eq!(mount(&config).await, Ok(Some(true)), "{mode}");
    }
    other_name.ssl_root_cert = Some(ca.clone());
    other_name.ssl_mode = Some(SslMode::VerifyCa);
    assert_eq!(mount(&other_name).await, Ok(Some(true)));
    other_name.ssl_mode = Some(SslMode::VerifyFull);
    let e = mount(&other_name).await.unwrap_err();
    assert!(e.contains("not valid for name"), "{e}");
    std::fs::remove_file(ca).unwrap();
}

/// A server that answers `answer` to a request for TLS and then hangs up if
/// it is `S` (yes); connections that do not ask, or that go on after `N`
/// (no), reach the fixture. Returns its port.
async fn tls_breaking_proxy(target: u16, answer: u8) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            tokio::spawn(async move {
                const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];
                let mut head = vec![0; 8];
                client.read_exact(&mut head).await.unwrap();
                if head == SSL_REQUEST {
                    client.write_all(&[answer]).await.unwrap();
                    if answer == b'S' {
                        return;
                    }
                    head.clear();
                }
                let mut server = TcpStream::connect(("127.0.0.1", target)).await.unwrap();
                server.write_all(&head).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    port
}

#[tokio::test]
async fn only_prefer_falls_back_to_an_unencrypted_connection() {
    let Some(config) = config() else { return };
    let driver: tokio_postgres::Config = config.connection_url.parse().unwrap();
    let port = driver.get_ports()[0];
    for answer in *b"NS" {
        let proxy = tls_breaking_proxy(port, answer).await;
        let mut config = config.clone();
        config.connection_url = config
            .connection_url
            .replace(&format!(":{port}/"), &format!(":{proxy}/"));
        assert_eq!(mount(&config).await, Ok(Some(false)));
        config.ssl_mode = Some(SslMode::Require);
        let e = mount(&config).await.unwrap_err();
        assert!(e.contains("TLS"), "{e}");
    }
}
