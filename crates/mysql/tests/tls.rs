//! `ssl_mode` against the MySQL fixture, whose certificate
//! (docker/mysql/init/02-tls.sh) is valid for 127.0.0.1 and not for
//! localhost. Skipped unless `ARNEB_TEST_MYSQL_URL` is set.

use std::path::PathBuf;

use arneb_catalog::CatalogProvider;
use arneb_mysql::{MysqlCatalog, MysqlConfig, SslMode};
use mysql_async::prelude::Queryable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn config() -> Option<(MysqlConfig, u16)> {
    let url = std::env::var("ARNEB_TEST_MYSQL_URL").ok();
    if url.is_none() {
        eprintln!("ARNEB_TEST_MYSQL_URL not set; skipping");
    }
    let opts = mysql_async::Opts::from_url(&url?).unwrap();
    let mut config = MysqlConfig::new(format!("mysql://127.0.0.1:{}", opts.tcp_port()));
    config.user = opts.user().map(String::from);
    config.password = opts.pass().map(String::from);
    Some((config, opts.tcp_port()))
}

/// Mounts the catalog and lists its schemas: whether it is encrypted, or
/// the error.
async fn mount(config: &MysqlConfig) -> Result<bool, String> {
    let catalog = MysqlCatalog::connect("my", config.clone())
        .await
        .map_err(|e| e.to_string())?;
    let schemas = catalog.try_schema_names().await.unwrap();
    assert!(schemas.contains(&"tpch".to_string()));
    Ok(catalog.encrypted())
}

/// The fixture's CA certificate, read over SQL into a file.
async fn fixture_ca(config: &MysqlConfig) -> PathBuf {
    let opts = mysql_async::OptsBuilder::from_opts(
        mysql_async::Opts::from_url(&config.connection_url).unwrap(),
    )
    .user(config.user.clone())
    .pass(config.password.clone());
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let pem: Option<String> = conn
        .query_first("SELECT pem FROM arneb_test.tls_ca")
        .await
        .expect("a mysql-data volume from before the TLS fixture has to be recreated");
    let path = std::env::temp_dir().join(format!("arneb-mysql-ca-{}.pem", std::process::id()));
    std::fs::write(&path, pem.unwrap()).unwrap();
    path
}

#[tokio::test]
async fn connections_are_encrypted_unless_disabled() {
    let Some((mut config, _)) = config() else {
        return;
    };
    assert_eq!(mount(&config).await, Ok(true), "the default");
    config.ssl_mode = SslMode::Require;
    assert_eq!(mount(&config).await, Ok(true));
    config.ssl_mode = SslMode::Disable;
    assert_eq!(mount(&config).await, Ok(false));
}

#[tokio::test]
async fn verify_full_checks_the_issuer_and_the_name() {
    let Some((mut config, _)) = config() else {
        return;
    };
    let ca = fixture_ca(&config).await;
    config.ssl_mode = SslMode::VerifyFull;
    // The system's trust store does not have the fixture's CA.
    assert!(mount(&config).await.is_err());
    config.ssl_root_cert = Some(ca.clone());
    assert_eq!(mount(&config).await, Ok(true));
    config.connection_url = config.connection_url.replace("127.0.0.1", "localhost");
    let e = mount(&config).await.unwrap_err();
    assert!(e.contains("not valid for name"), "{e}");
    std::fs::remove_file(ca).unwrap();
}

/// How [`tls_breaking_proxy`] keeps clients from using TLS.
#[derive(Clone, Copy, PartialEq)]
enum Break {
    /// The server's greeting does not offer it.
    NotOffered,
    /// The connection ends when the client asks for it.
    HangUp,
}

/// Reads one protocol packet, header included.
async fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
    let mut packet = vec![0; 4];
    stream.read_exact(&mut packet).await.unwrap();
    let len = u32::from_le_bytes([packet[0], packet[1], packet[2], 0]) as usize;
    packet.resize(4 + len, 0);
    stream.read_exact(&mut packet[4..]).await.unwrap();
    packet
}

/// The fixture without usable TLS. Returns the port.
async fn tls_breaking_proxy(target: u16, how: Break) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut server = TcpStream::connect(("127.0.0.1", target)).await.unwrap();
                let mut greeting = read_packet(&mut server).await;
                if how == Break::NotOffered {
                    // Header, protocol version, NUL-terminated server
                    // version, thread id, 8 bytes of salt, filler; then the
                    // lower capability flags, with CLIENT_SSL = 0x0800.
                    let version_end = 5 + greeting[5..].iter().position(|&b| b == 0).unwrap();
                    greeting[version_end + 1 + 4 + 8 + 1 + 1] &= !0x08;
                }
                client.write_all(&greeting).await.unwrap();
                let reply = read_packet(&mut client).await;
                // An SSLRequest is the fixed part of the login packet.
                if reply.len() == 4 + 32 {
                    return;
                }
                server.write_all(&reply).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    port
}

#[tokio::test]
async fn only_prefer_falls_back_to_an_unencrypted_connection() {
    let Some((config, port)) = config() else {
        return;
    };
    for how in [Break::NotOffered, Break::HangUp] {
        let proxy = tls_breaking_proxy(port, how).await;
        let mut config = config.clone();
        config.connection_url = format!("mysql://127.0.0.1:{proxy}");
        assert_eq!(mount(&config).await, Ok(false));
        config.ssl_mode = SslMode::Require;
        mount(&config).await.unwrap_err();
    }
}
