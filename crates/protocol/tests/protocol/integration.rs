use std::sync::Arc;

use arrow::array::{Int32Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol as _;

/// Helper to start a server on a random port and return the address.
async fn start_test_server(
    catalog_manager: Arc<CatalogManager>,
    connector_registry: Arc<ConnectorRegistry>,
) -> String {
    // Bind to port 0 to get a random available port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let handler_factory = Arc::new(arneb_protocol::__private::HandlerFactory {
        engine: arneb_engine::Engine::builder(catalog_manager, connector_registry).build(),
        auth: arneb_protocol::AuthMethod::None,
        tls_required: false,
        backend_keys: Default::default(),
    });

    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let handler = handler_factory.clone();
            tokio::spawn(async move {
                let _ = pgwire::tokio::process_socket(socket, None, handler).await;
            });
        }
    });

    addr
}

fn create_empty_server_state() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    let connector_registry = Arc::new(ConnectorRegistry::new());
    (catalog_manager, connector_registry)
}

fn create_server_with_users_table() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int32, false),
        Field::new("name", ArrowDataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["Alice", "Bob", "Carol"])),
        ],
    )
    .unwrap();

    let mem_table = Arc::new(MemoryTable::new(
        vec![
            ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ],
        vec![batch],
    ));

    let mem_schema = Arc::new(MemorySchema::new());
    mem_schema.register_table("users", mem_table);
    let mem_catalog = Arc::new(MemoryCatalog::new());
    mem_catalog.register_schema("default", mem_schema);

    // Keep a reference to the MemoryCatalog for the ConnectorFactory
    let factory = MemoryConnectorFactory::new(mem_catalog.clone(), "default");

    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    catalog_manager.register_catalog("memory", mem_catalog);

    let connector_registry = ConnectorRegistry::new();
    connector_registry.register("memory", Arc::new(factory));

    (catalog_manager, Arc::new(connector_registry))
}

/// Build a PostgreSQL startup message for protocol v3.
fn build_startup_message(user: &str, database: &str) -> Vec<u8> {
    let mut params = Vec::new();
    params.extend_from_slice(b"user\0");
    params.extend_from_slice(user.as_bytes());
    params.push(0);
    params.extend_from_slice(b"database\0");
    params.extend_from_slice(database.as_bytes());
    params.push(0);
    params.push(0); // terminator

    let len = 4 + 4 + params.len(); // length + version + params
    let mut msg = Vec::new();
    msg.extend_from_slice(&(len as i32).to_be_bytes());
    msg.extend_from_slice(&196608i32.to_be_bytes()); // version 3.0
    msg.extend_from_slice(&params);
    msg
}

/// Build a PostgreSQL Query message.
fn build_query_message(sql: &str) -> Vec<u8> {
    let mut msg = Vec::new();
    msg.push(b'Q'); // Query message type
    let len = 4 + sql.len() + 1; // length + sql + null terminator
    msg.extend_from_slice(&(len as i32).to_be_bytes());
    msg.extend_from_slice(sql.as_bytes());
    msg.push(0);
    msg
}

/// Build a PostgreSQL Terminate message.
fn build_terminate_message() -> Vec<u8> {
    let mut msg = Vec::new();
    msg.push(b'X'); // Terminate
    msg.extend_from_slice(&4i32.to_be_bytes());
    msg
}

/// Everything the server sends until it is ready for the next query.
async fn read_response(stream: &mut TcpStream) -> Vec<u8> {
    let read = async {
        let mut response = Vec::new();
        loop {
            let mut header = [0u8; 5];
            stream.read_exact(&mut header).await.unwrap();
            let len = i32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            stream.read_exact(&mut body).await.unwrap();
            response.extend_from_slice(&header);
            response.extend_from_slice(&body);
            if header[0] == b'Z' {
                return response;
            }
        }
    };
    // Only a server that hangs takes this long.
    tokio::time::timeout(std::time::Duration::from_secs(60), read)
        .await
        .expect("no ReadyForQuery from the server")
}

/// Check if response contains a specific message type byte.
fn response_contains_message_type(data: &[u8], msg_type: u8) -> bool {
    let mut pos = 0;
    while pos < data.len() {
        if data[pos] == msg_type {
            return true;
        }
        // Skip to next message: type(1) + length(4) + payload
        if pos + 5 <= data.len() {
            let len =
                i32::from_be_bytes([data[pos + 1], data[pos + 2], data[pos + 3], data[pos + 4]])
                    as usize;
            pos += 1 + len;
        } else {
            break;
        }
    }
    false
}

#[tokio::test]
async fn test_startup_handshake() {
    let (cm, cr) = create_empty_server_state();
    let addr = start_test_server(cm, cr).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    let startup = build_startup_message("testuser", "testdb");
    stream.write_all(&startup).await.unwrap();

    let response = read_response(&mut stream).await;

    // Response should contain 'R' (Authentication) and 'Z' (ReadyForQuery)
    assert!(
        response_contains_message_type(&response, b'R'),
        "expected AuthenticationOk (R)"
    );
    assert!(
        response_contains_message_type(&response, b'Z'),
        "expected ReadyForQuery (Z)"
    );
}

#[tokio::test]
async fn test_terminate_closes_gracefully() {
    let (cm, cr) = create_empty_server_state();
    let addr = start_test_server(cm, cr).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream
        .write_all(&build_startup_message("testuser", "testdb"))
        .await
        .unwrap();
    let _ = read_response(&mut stream).await;

    // Send terminate
    stream.write_all(&build_terminate_message()).await.unwrap();

    // Connection should close — further reads should return 0 bytes
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(std::time::Duration::from_millis(500), stream.read(&mut buf))
        .await
        .unwrap_or(Ok(0))
        .unwrap_or(0);
    assert_eq!(n, 0, "expected connection to be closed after Terminate");
}

#[tokio::test]
async fn test_invalid_sql_returns_error() {
    let (cm, cr) = create_empty_server_state();
    let addr = start_test_server(cm, cr).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream
        .write_all(&build_startup_message("testuser", "testdb"))
        .await
        .unwrap();
    let _ = read_response(&mut stream).await;

    // Send invalid SQL
    stream
        .write_all(&build_query_message("SELEC * FROM users"))
        .await
        .unwrap();
    let response = read_response(&mut stream).await;

    // Should contain ErrorResponse ('E') and ReadyForQuery ('Z')
    assert!(
        response_contains_message_type(&response, b'E'),
        "expected ErrorResponse (E) for invalid SQL"
    );
    assert!(
        response_contains_message_type(&response, b'Z'),
        "expected ReadyForQuery (Z) after error"
    );
}

#[tokio::test]
async fn test_plan_error_includes_source_location() {
    // A typo'd column should produce an error whose body carries the
    // `line X:Y:` prefix rendered by the diagnostic layer. This
    // exercises the source-span plumbing end-to-end: parser → planner
    // → render_plan_error → pgwire ErrorResponse.
    let (cm, cr) = create_server_with_users_table();
    let addr = start_test_server(cm, cr).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream
        .write_all(&build_startup_message("testuser", "testdb"))
        .await
        .unwrap();
    let _ = read_response(&mut stream).await;

    stream
        .write_all(&build_query_message("SELECT nonexistent FROM users"))
        .await
        .unwrap();
    let response = read_response(&mut stream).await;

    assert!(
        response_contains_message_type(&response, b'E'),
        "expected ErrorResponse for unknown column"
    );

    // The M(essage) field of the ErrorResponse should include a
    // `line X:Y:` marker or a caret '^'. We scan the whole response
    // payload — pgwire ErrorResponse is a sequence of tagged fields and
    // we don't need to parse it precisely for a presence check.
    let body = String::from_utf8_lossy(&response);
    assert!(
        body.contains("line 1:") || body.contains('^'),
        "expected line:col marker or caret in error body, got: {body}"
    );
    // And the column name itself should still be in the message.
    assert!(
        body.contains("nonexistent"),
        "expected column name in error body, got: {body}"
    );
}

#[tokio::test]
async fn test_select_from_memory_table() {
    let (cm, cr) = create_server_with_users_table();
    let addr = start_test_server(cm, cr).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    stream
        .write_all(&build_startup_message("testuser", "testdb"))
        .await
        .unwrap();
    let _ = read_response(&mut stream).await;

    // Query the users table
    stream
        .write_all(&build_query_message("SELECT id, name FROM users"))
        .await
        .unwrap();
    let response = read_response(&mut stream).await;

    // Should contain RowDescription ('T'), DataRow ('D'), CommandComplete ('C'), ReadyForQuery ('Z')
    assert!(
        response_contains_message_type(&response, b'T'),
        "expected RowDescription (T)"
    );
    assert!(
        response_contains_message_type(&response, b'D'),
        "expected DataRow (D)"
    );
    assert!(
        response_contains_message_type(&response, b'C'),
        "expected CommandComplete (C)"
    );
    assert!(
        response_contains_message_type(&response, b'Z'),
        "expected ReadyForQuery (Z)"
    );
}

/// Run `sql` over a real pgwire client and return every cell as text
/// (`None` for SQL NULL).
async fn simple_query_cells(addr: &str, sql: &str) -> Vec<Vec<Option<String>>> {
    let (host, port) = addr.rsplit_once(':').unwrap();
    let (client, connection) = tokio_postgres::Config::new()
        .host(host)
        .port(port.parse().unwrap())
        .user("testuser")
        .dbname("testdb")
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
        .simple_query(sql)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_string))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// A NULL-typed column (`SELECT NULL`) is sent as SQL NULL, not as the
/// debug text of the whole Arrow array (`NullArray(3)`).
#[tokio::test]
async fn test_null_typed_column_is_sql_null() {
    let (cm, cr) = create_server_with_users_table();
    let addr = start_test_server(cm, cr).await;

    assert_eq!(
        simple_query_cells(&addr, "SELECT NULL").await,
        vec![vec![None]]
    );
    assert_eq!(
        simple_query_cells(&addr, "SELECT id, NULL AS n FROM users ORDER BY id").await,
        vec![
            vec![Some("1".to_string()), None],
            vec![Some("2".to_string()), None],
            vec![Some("3".to_string()), None],
        ]
    );
}

/// Decimal literals reach a PostgreSQL client as NUMERIC with exact text
/// (sign kept below 1), and exponent literals as DOUBLE.
#[tokio::test]
async fn test_decimal_literal_is_numeric_over_pgwire() {
    use tokio_postgres::types::Type;
    use tokio_postgres::SimpleQueryMessage;

    let (cm, cr) = create_empty_server_state();
    let addr = start_test_server(cm, cr).await;
    let port = addr.rsplit(':').next().unwrap();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=test"),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);

    let msgs = client.simple_query("SELECT 1.5, -0.05, 1e3").await.unwrap();
    let Some(SimpleQueryMessage::Row(row)) = msgs
        .iter()
        .find(|m| matches!(m, SimpleQueryMessage::Row(_)))
    else {
        panic!("no row: {msgs:?}");
    };
    assert_eq!(
        (row.get(0), row.get(1), row.get(2)),
        (Some("1.5"), Some("-0.05"), Some("1000"))
    );

    let stmt = client.prepare("SELECT 1.5, 1e3").await.unwrap();
    let types: Vec<Type> = stmt.columns().iter().map(|c| c.type_().clone()).collect();
    assert_eq!(types, vec![Type::NUMERIC, Type::FLOAT8]);
}
