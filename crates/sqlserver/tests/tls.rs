//! `ssl_mode` against the SQL Server fixture, whose certificate
//! (docker/sqlserver/entrypoint.sh) is valid for 127.0.0.1 and not for
//! localhost. Skipped unless `ARNEB_TEST_SQLSERVER_URL` is set.

mod common;

use std::path::PathBuf;

use arneb_catalog::CatalogProvider;
use arneb_sqlserver::{SqlServerCatalog, SqlServerConfig, SslMode};
use common::client;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Mounts the catalog and lists its schemas: whether it is encrypted, or
/// the error.
async fn mount(config: &SqlServerConfig) -> Result<bool, String> {
    let catalog = SqlServerCatalog::connect("ms", config.clone())
        .await
        .map_err(|e| e.to_string())?;
    let schemas = catalog.try_schema_names().await.unwrap();
    assert!(schemas.contains(&"tpch".to_string()));
    Ok(catalog.encrypted())
}

/// The fixture's CA certificate, read over SQL into a file.
async fn fixture_ca(config: &SqlServerConfig) -> PathBuf {
    let row = client(config)
        .await
        .simple_query("SELECT pem FROM arneb_test.tls_ca")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    let path = std::env::temp_dir().join(format!("arneb-mssql-ca-{}.pem", std::process::id()));
    std::fs::write(&path, row.get::<&str, _>(0).unwrap()).unwrap();
    path
}

#[tokio::test]
async fn connections_are_encrypted_unless_disabled() {
    let mut config = require_sqlserver!();
    assert_eq!(mount(&config).await, Ok(true), "the default");
    config.ssl_mode = SslMode::Require;
    assert_eq!(mount(&config).await, Ok(true));
    config.ssl_mode = SslMode::Disable;
    assert_eq!(mount(&config).await, Ok(false));
}

#[tokio::test]
async fn verify_full_checks_the_issuer_and_the_name() {
    let mut config = require_sqlserver!();
    let ca = fixture_ca(&config).await;
    config.ssl_mode = SslMode::VerifyFull;
    // The system's trust store does not have the fixture's CA.
    let e = mount(&config).await.unwrap_err();
    assert!(e.contains("TLS"), "{e}");
    config.ssl_root_cert = Some(ca.clone());
    assert_eq!(mount(&config).await, Ok(true));
    config.connection_url = config.connection_url.replace("127.0.0.1", "localhost");
    let e = mount(&config).await.unwrap_err();
    assert!(e.contains("not valid for name"), "{e}");
    std::fs::remove_file(ca).unwrap();
}

/// What a pre-login packet says about encryption.
const NOT_SUPPORTED: u8 = 2;

/// Reads one TDS packet, header included.
async fn read_packet(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut packet = vec![0; 8];
    stream.read_exact(&mut packet).await?;
    let len = usize::from(u16::from_be_bytes([packet[2], packet[3]]));
    packet.resize(len, 0);
    stream.read_exact(&mut packet[8..]).await?;
    Ok(packet)
}

/// The byte that holds the encryption option of a pre-login packet.
fn encryption(packet: &mut [u8]) -> &mut u8 {
    // After the header: (token, offset, length) entries, 0xff at the end.
    let entry = (8..packet.len())
        .step_by(5)
        .take_while(|&i| packet[i] != 0xff)
        .find(|&i| packet[i] == 1)
        .expect("an encryption option");
    let offset = u16::from_be_bytes([packet[entry + 1], packet[entry + 2]]);
    &mut packet[8 + usize::from(offset)]
}

/// The fixture as a server without TLS. Returns the port.
async fn proxy_without_tls(target: String) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let target = target.clone();
            tokio::spawn(async move {
                let mut server = TcpStream::connect(target).await.unwrap();
                let mut asked = read_packet(&mut client).await?;
                *encryption(&mut asked) = NOT_SUPPORTED;
                server.write_all(&asked).await?;
                let mut answer = read_packet(&mut server).await?;
                assert_eq!(*encryption(&mut answer), NOT_SUPPORTED);
                client.write_all(&answer).await?;
                tokio::io::copy_bidirectional(&mut client, &mut server).await
            });
        }
    });
    port
}

#[tokio::test]
async fn only_prefer_falls_back_to_an_unencrypted_connection() {
    let mut config = require_sqlserver!();
    let url = url::Url::parse(&config.connection_url).unwrap();
    let target = format!("127.0.0.1:{}", url.port().unwrap());
    let proxy = proxy_without_tls(target).await;
    let mut url = url;
    url.set_port(Some(proxy)).unwrap();
    config.connection_url = url.to_string();
    assert_eq!(mount(&config).await, Ok(false));
    config.ssl_mode = SslMode::Require;
    mount(&config).await.unwrap_err();
}
