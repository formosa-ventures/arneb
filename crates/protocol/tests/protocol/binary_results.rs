//! Result columns honor the format codes the client sent in Bind (G6 stage
//! 2b-2, Task 10): text, binary, or one code per column. The simple query
//! protocol stays text.
//!
//! tokio-postgres `query()` asks for every result column in binary, as
//! pgJDBC does from a server-prepared statement's 5th execution on.

use std::error::Error;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int64Builder, ListBuilder, StringArray, StringBuilder,
    StructArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType as ArrowDataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use bytes::{Buf, BytesMut};
use chrono::{NaiveDate, NaiveDateTime};
use postgres_protocol::message::{backend, frontend};
use rust_decimal::Decimal;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::NoTls;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};

/// A 38-digit value at scale 2: past `rust_decimal`'s 28 digits.
const BIG: i128 = 12_345_678_901_234_567_890_123_456_789_012_345_678;

/// `file.default.typed`: one row of known values, then one row of NULLs.
fn typed() -> Arc<MemoryTable> {
    let mut la = ListBuilder::new(Int64Builder::new());
    la.append_value([Some(1), None, Some(-3)]);
    la.append_null();
    let mut ls = ListBuilder::new(StringBuilder::new());
    ls.append_value([Some("a"), Some("b c"), None]);
    ls.append_null();
    let ts = NaiveDate::from_ymd_opt(2024, 3, 9)
        .unwrap()
        .and_hms_micro_opt(13, 45, 7, 123_456)
        .unwrap()
        .and_utc()
        .timestamp_micros();
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("s", Arc::new(Int16Array::from(vec![Some(-7), None]))),
        ("i", Arc::new(Int32Array::from(vec![Some(70_000), None]))),
        ("l", Arc::new(Int64Array::from(vec![Some(1 << 40), None]))),
        ("r", Arc::new(Float32Array::from(vec![Some(1.5), None]))),
        ("d", Arc::new(Float64Array::from(vec![Some(-2.25), None]))),
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("t", Arc::new(StringArray::from(vec![Some("héllo"), None]))),
        (
            "n",
            Arc::new(
                Decimal128Array::from(vec![Some(-12_345), None])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
        ),
        (
            "nb",
            Arc::new(
                Decimal128Array::from(vec![Some(BIG), None])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
        ),
        ("dt", Arc::new(Date32Array::from(vec![Some(19_791), None]))),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![Some(ts), None])),
        ),
        (
            "by",
            Arc::new(BinaryArray::from(vec![Some(&b"\x00\xffab"[..]), None])),
        ),
        ("la", Arc::new(la.finish())),
        ("ls", Arc::new(ls.finish())),
    ];
    let schema = Arc::new(Schema::new(
        cols.iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let infos = cols
        .iter()
        .map(|(n, a)| ColumnInfo {
            name: n.to_string(),
            data_type: DataType::try_from(a.data_type().clone()).unwrap(),
            nullable: true,
        })
        .collect();
    let batch = RecordBatch::try_new(schema, cols.into_iter().map(|(_, a)| a).collect()).unwrap();
    Arc::new(MemoryTable::new(infos, vec![batch]))
}

fn nation() -> Arc<MemoryTable> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n_nationkey", ArrowDataType::Int32, false),
        Field::new("n_name", ArrowDataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ALGERIA", "ARGENTINA"])),
        ],
    )
    .unwrap();
    Arc::new(MemoryTable::new(
        vec![
            ColumnInfo {
                name: "n_nationkey".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "n_name".into(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ],
        vec![batch],
    ))
}

/// `file.default.composite`: a struct column, as a Parquet file with a
/// nested group reads.
fn composite() -> Arc<MemoryTable> {
    let fields = Fields::from(vec![
        Field::new("x", ArrowDataType::Int32, true),
        Field::new("n", ArrowDataType::Utf8, true),
    ]);
    let p = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a"])),
        ],
        None,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "p",
        ArrowDataType::Struct(fields),
        true,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(p) as ArrayRef]).unwrap();
    Arc::new(MemoryTable::new(
        vec![ColumnInfo {
            name: "p".into(),
            data_type: DataType::try_from(schema.field(0).data_type().clone()).unwrap(),
            nullable: true,
        }],
        vec![batch],
    ))
}

async fn pg_server() -> u16 {
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("typed", typed());
    schema.register_table("composite", composite());
    schema.register_table("nation", nation());
    let file = Arc::new(MemoryCatalog::new());
    file.register_schema("default", schema);
    let cm = CatalogManager::new("file", "default");
    cm.register_catalog("file", file.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "file",
        Arc::new(MemoryConnectorFactory::new(file, "default")),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        Arc::new(cm),
        Arc::new(registry),
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    port
}

async fn connect(port: u16) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=smoke dbname=file"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    client
}

async fn single_row(
    client: &tokio_postgres::Client,
    query: &str,
) -> tokio_postgres::SimpleQueryRow {
    let messages = client.simple_query(query).await.unwrap();
    let mut rows = messages.into_iter().filter_map(
        |message: tokio_postgres::SimpleQueryMessage| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        },
    );

    let row = rows.next().expect("expected one row");

    assert!(rows.next().is_none(), "{query}");

    row
}

#[tokio::test]
async fn metadata_names_in_values_and_comments_do_not_redirect_reads() {
    let _counter = crate::support::FALLBACK_COUNTER.lock().await;
    let before = arneb_common::metrics::pg_catalog_fallbacks();
    let client = connect(pg_server().await).await;
    let sql = "SELECT n_name FROM nation WHERE n_nationkey = 1";

    let statement = client
        .prepare_typed(&format!("{sql} AND n_name <> $1"), &[Type::TEXT])
        .await
        .unwrap();

    for value in [
        "ordinary",
        "information_schema.tables",
        "pg_catalog.pg_class",
        "version()",
        "system.runtime.queries",
        "ordinary again",
    ] {
        for suffix in [
            format!("AND n_name <> '{value}'"),
            format!("/* {value} */"),
            format!("-- {value}"),
        ] {
            let query = format!("{sql} {suffix}");
            let row = single_row(&client, &query).await;

            assert_eq!(row.len(), 1, "{query}");
            assert_eq!(row.get("n_name"), Some("ARGENTINA"), "{query}");
        }

        let row = client.query_one(&statement, &[&value]).await.unwrap();

        assert_eq!(row.len(), 1, "{value}");
        assert_eq!(row.get::<_, String>("n_name"), "ARGENTINA", "{value}");
    }

    assert_eq!(arneb_common::metrics::pg_catalog_fallbacks(), before);
}

#[tokio::test]
async fn unqualified_pg_class_reports_missing_column() {
    let client = connect(pg_server().await).await;
    let sql = "SELECT nosuch FROM pg_class";

    crate::support::assert_query_error(&client, sql, "column not found: nosuch").await;
}

#[tokio::test]
async fn unqualified_pg_class_insert_rejects_snapshot_writes() {
    let client = connect(pg_server().await).await;
    let sql = "INSERT INTO nation SELECT relname, 1 FROM pg_class";

    let err = client.simple_query(sql).await.unwrap_err();

    assert_eq!(err.code().unwrap().code(), "42501", "{sql}: {err:?}");

    let row = single_row(&client, "SELECT count(*) FROM nation").await;

    assert_eq!(row.get(0), Some("2"));
}

#[tokio::test]
async fn unqualified_pg_class_join_reports_missing_table() {
    let client = connect(pg_server().await).await;
    let sql = "SELECT n_name FROM nation JOIN pg_class ON relname = n_name";

    crate::support::assert_query_error(&client, sql, "table not found").await;
}

#[tokio::test]
async fn unqualified_pg_class_resolves_to_visible_cte() {
    let client = connect(pg_server().await).await;
    let sql = "WITH pg_class AS (SELECT * FROM nation) SELECT * FROM pg_class";

    let mut names = Vec::new();

    for message in client.simple_query(sql).await.unwrap() {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
            assert_eq!(row.len(), 2);
            names.push(row.get("n_name").unwrap().to_owned());
        }
    }

    names.sort_unstable();

    assert_eq!(names, ["ALGERIA", "ARGENTINA"]);

    let statement = client.prepare(sql).await.unwrap();
    let rows = client.query(&statement, &[]).await.unwrap();
    let mut prepared_names: Vec<&str> = rows
        .iter()
        .map(|row: &tokio_postgres::Row| row.get("n_name"))
        .collect();

    prepared_names.sort_unstable();

    assert_eq!(prepared_names, names);
}

#[tokio::test]
async fn runtime_table_accepts_comments_and_spaces_between_identifiers() {
    let client = connect(pg_server().await).await;

    for name in [
        "system.runtime.queries",
        "system . runtime . queries",
        "system./*test*/runtime.queries",
        r#""system"."runtime"."queries""#,
    ] {
        let query = format!("SELECT 1 FROM {name} LIMIT 1");
        let row = single_row(&client, &query).await;

        assert_eq!(row.get(0), Some("1"), "{query}");
    }
}

/// The raw binary bytes of a `numeric` value, for a value past
/// `rust_decimal`'s range: decoding succeeds and yields the base-10000
/// digits.
#[derive(Debug, PartialEq)]
struct RawNumeric {
    weight: i16,
    negative: bool,
    dscale: u16,
    digits: Vec<i16>,
}

impl<'a> FromSql<'a> for RawNumeric {
    fn from_sql(_: &Type, mut raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let ndigits = raw.get_i16();
        let weight = raw.get_i16();
        let sign = raw.get_u16();
        let dscale = raw.get_u16();
        let digits = (0..ndigits).map(|_| raw.get_i16()).collect();
        if !raw.is_empty() {
            return Err("trailing bytes after numeric digits".into());
        }
        Ok(Self {
            weight,
            negative: sign == 0x4000,
            dscale,
            digits,
        })
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

const TYPED_SQL: &str = "SELECT s, i, l, r, d, b, t, n, nb, CAST(nb AS VARCHAR) AS nbs, dt, ts, \
     by, la, ls, CAST(t AS CHAR(7)) AS c FROM typed";

#[tokio::test]
async fn tokio_postgres_query_reads_binary_results() {
    let client = connect(pg_server().await).await;
    let rows = client.query(TYPED_SQL, &[]).await.unwrap();
    assert_eq!(rows.len(), 2);
    let (v, nulls) = (&rows[0], &rows[1]);

    assert_eq!(v.get::<_, i16>("s"), -7);
    assert_eq!(v.get::<_, i32>("i"), 70_000);
    assert_eq!(v.get::<_, i64>("l"), 1 << 40);
    assert_eq!(v.get::<_, f32>("r"), 1.5);
    assert_eq!(v.get::<_, f64>("d"), -2.25);
    assert!(v.get::<_, bool>("b"));
    assert_eq!(v.get::<_, String>("t"), "héllo");
    assert_eq!(v.get::<_, String>("c"), "héllo  ");
    assert_eq!(v.get::<_, Decimal>("n"), Decimal::new(-12_345, 2));
    // 38 digits: decode the raw form and compare it to the text sibling.
    let big: RawNumeric = v.get("nb");
    assert_eq!(
        v.get::<_, String>("nbs"),
        "123456789012345678901234567890123456.78"
    );
    assert_eq!(
        big,
        RawNumeric {
            weight: 8,
            negative: false,
            dscale: 2,
            digits: vec![1234, 5678, 9012, 3456, 7890, 1234, 5678, 9012, 3456, 7800],
        }
    );
    assert_eq!(
        v.get::<_, NaiveDate>("dt"),
        NaiveDate::from_ymd_opt(2024, 3, 9).unwrap()
    );
    assert_eq!(
        v.get::<_, NaiveDateTime>("ts"),
        NaiveDate::from_ymd_opt(2024, 3, 9)
            .unwrap()
            .and_hms_micro_opt(13, 45, 7, 123_456)
            .unwrap()
    );
    assert_eq!(v.get::<_, Vec<u8>>("by"), b"\x00\xffab".to_vec());
    assert_eq!(
        v.get::<_, Vec<Option<i64>>>("la"),
        vec![Some(1), None, Some(-3)]
    );
    assert_eq!(
        v.get::<_, Vec<Option<String>>>("ls"),
        vec![Some("a".to_string()), Some("b c".to_string()), None]
    );

    for col in 0..nulls.len() {
        assert!(
            nulls.try_get::<_, Option<RawAny>>(col).unwrap().is_none(),
            "column {col} of the NULL row is not NULL"
        );
    }
}

/// Any value, for the NULL checks.
struct RawAny;

impl<'a> FromSql<'a> for RawAny {
    fn from_sql(_: &Type, _: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(RawAny)
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

#[tokio::test]
async fn small_numerics_in_binary() {
    let client = connect(pg_server().await).await;
    let row = client
        .query_one(
            "SELECT CAST(0.05 AS DECIMAL(10, 2)) AS small, CAST(0 AS DECIMAL(10, 2)) AS zero \
             FROM typed WHERE s = -7",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Decimal>("small"), Decimal::new(5, 2));
    assert_eq!(row.get::<_, Decimal>("zero"), Decimal::new(0, 2));
}

/// Writes `messages` and reads backend messages until ReadyForQuery,
/// returning them in order.
async fn exchange(stream: &mut TcpStream, out: BytesMut) -> Vec<backend::Message> {
    stream.write_all(&out).await.unwrap();
    let mut buf = BytesMut::new();
    let mut messages = Vec::new();
    loop {
        while let Some(message) = backend::Message::parse(&mut buf).unwrap() {
            let done = matches!(message, backend::Message::ReadyForQuery(_));
            messages.push(message);
            if done {
                return messages;
            }
        }
        if stream.read_buf(&mut buf).await.unwrap() == 0 {
            panic!("connection closed");
        }
    }
}

async fn raw_connect(port: u16) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut out = BytesMut::new();
    frontend::startup_message([("user", "smoke"), ("database", "file")], &mut out).unwrap();
    let messages = exchange(&mut stream, out).await;
    assert!(messages
        .iter()
        .any(|m| matches!(m, backend::Message::AuthenticationOk)));
    stream
}

fn parse_and_bind(sql: &str, oids: &[u32], formats: &[i16], params: &[&[u8]]) -> BytesMut {
    parse_and_bind_with_result_formats(sql, oids, formats, params, &[])
}

fn parse_and_bind_with_result_formats(
    sql: &str,
    oids: &[u32],
    parameter_formats: &[i16],
    params: &[&[u8]],
    result_formats: &[i16],
) -> BytesMut {
    let mut out = BytesMut::new();

    frontend::parse("", sql, oids.iter().copied(), &mut out).unwrap();
    frontend::bind(
        "",
        "",
        parameter_formats.iter().copied(),
        params.iter(),
        |value: &&[u8], buf: &mut BytesMut| {
            buf.extend_from_slice(value);
            Ok(postgres_protocol::IsNull::No)
        },
        result_formats.iter().copied(),
        &mut out,
    )
    .map_err(|_: frontend::BindError| "bind")
    .unwrap();

    out
}

// Send Bind without Execute to check that the server rejects invalid portals.
async fn bind_only(
    stream: &mut TcpStream,
    sql: &str,
    formats: &[i16],
    params: &[&[u8]],
) -> Vec<backend::Message> {
    let mut out = parse_and_bind(sql, &[], formats, params);
    frontend::sync(&mut out);

    exchange(stream, out).await
}

#[tokio::test]
async fn text_portals_preserve_declared_integer_widths() {
    use fallible_iterator::FallibleIterator;

    let mut stream = raw_connect(pg_server().await).await;
    let types = [Type::INT2, Type::INT4, Type::INT8];
    let oids = types.map(|ty| ty.oid());
    let out = parse_and_bind(
        "SELECT $1 AS small, $2 AS medium, $3 AS large, $1 AS repeated, 1 AS literal",
        &oids,
        &[0],
        &[b"-7", b"42", b"9000000000"],
    );

    let messages = execute_bound_portal(&mut stream, out).await;

    let fields = messages.iter().find_map(|message| match message {
        backend::Message::RowDescription(body) => Some(
            body.fields()
                .map(|field| Ok((field.type_oid(), field.format())))
                .collect::<Vec<_>>()
                .unwrap(),
        ),
        _ => None,
    });

    assert_eq!(
        fields.unwrap(),
        [
            (oids[0], 0),
            (oids[1], 0),
            (oids[2], 0),
            (oids[0], 0),
            (oids[2], 0)
        ]
    );
    assert!(messages
        .iter()
        .any(|m| matches!(m, backend::Message::DataRow(_))));
}

#[tokio::test]
async fn projected_numeric_parameters_keep_statement_oids() {
    use backend::Message::*;
    use fallible_iterator::FallibleIterator;

    let mut stream = raw_connect(pg_server().await).await;

    for (sql, oids, expected, input) in [
        ("SELECT $1", &[1700][..], &[1700][..], None),
        ("SELECT $1::BIGINT, $1", &[21], &[20, 21], None),
        ("SELECT $1::SMALLINT, $1", &[], &[21, 21], None),
        (
            "SELECT $1::SMALLINT, $1",
            &[],
            &[21, 21],
            Some(b"1".as_slice()),
        ),
    ] {
        for format in [0, 1] {
            let mut out = BytesMut::new();

            frontend::parse("", sql, oids.iter().copied(), &mut out).unwrap();
            frontend::describe(b'S', "", &mut out).unwrap();

            frontend::bind(
                "",
                "",
                [0],
                [input],
                |value: Option<&[u8]>, buf: &mut BytesMut| {
                    if let Some(bytes) = value {
                        buf.extend_from_slice(bytes);
                        Ok(postgres_protocol::IsNull::No)
                    } else {
                        Ok(postgres_protocol::IsNull::Yes)
                    }
                },
                [format],
                &mut out,
            )
            .map_err(|_: frontend::BindError| "bind")
            .unwrap();

            frontend::describe(b'P', "", &mut out).unwrap();
            frontend::execute("", 0, &mut out).unwrap();
            frontend::sync(&mut out);

            let messages = exchange(&mut stream, out).await;
            let [ParseComplete, ParameterDescription(_), RowDescription(statement), BindComplete, RowDescription(portal), DataRow(row), CommandComplete(_), ReadyForQuery(_)] =
                messages.as_slice()
            else {
                panic!("unexpected response for {sql}, format {format}");
            };

            for description in [statement, portal] {
                let types = description
                    .fields()
                    .map(|f: backend::Field<'_>| Ok(f.type_oid()))
                    .collect::<Vec<_>>()
                    .unwrap();

                assert_eq!(types, expected, "{sql}, format {format}");
            }

            let wanted = if format == 1 {
                input.map(|_: &[u8]| &[0, 1][..])
            } else {
                input
            };
            let cells = row.ranges().collect::<Vec<_>>().unwrap();

            assert_eq!(cells.len(), expected.len());

            for cell in cells {
                let bytes = cell.map(|r: std::ops::Range<usize>| &row.buffer()[r]);

                assert_eq!(bytes, wanted, "{sql}, format {format}");
            }
        }
    }
}

#[tokio::test]
async fn text_portals_preserve_declared_float_special_values() {
    use fallible_iterator::FallibleIterator;

    let mut stream = raw_connect(pg_server().await).await;
    for (ty, input) in [
        (Type::FLOAT8, "NaN"),
        (Type::FLOAT8, "Infinity"),
        (Type::FLOAT8, "-Infinity"),
        (Type::FLOAT4, "NaN"),
        (Type::VARCHAR, "NaN"),
    ] {
        let out = parse_and_bind("SELECT $1 AS x", &[ty.oid()], &[0], &[input.as_bytes()]);
        let messages = execute_bound_portal(&mut stream, out).await;

        let mut oid = None;
        let mut value = None;
        for message in &messages {
            match message {
                backend::Message::RowDescription(body) => {
                    let field = body.fields().next().unwrap().unwrap();
                    assert_eq!(field.format(), 0);
                    oid = Some(field.type_oid());
                }
                backend::Message::DataRow(row) => {
                    let range = row.ranges().next().unwrap().unwrap().unwrap();
                    value = Some(std::str::from_utf8(&row.buffer()[range]).unwrap());
                }
                _ => {}
            }
        }

        let oid = oid.expect("missing RowDescription");
        let value = value.expect("missing DataRow");
        if ty == Type::FLOAT4 {
            assert!([Type::FLOAT4.oid(), Type::FLOAT8.oid()].contains(&oid));
        } else {
            assert_eq!(oid, ty.oid(), "{ty} input {input}");
        }
        if ty == Type::VARCHAR {
            assert_eq!(value, input);
        } else if input == "NaN" {
            assert!(value.parse::<f64>().unwrap().is_nan());
        } else {
            assert_eq!(value.parse::<f64>().unwrap(), input.parse::<f64>().unwrap());
        }
    }
}

fn single_text_result(messages: &[backend::Message]) -> Result<&str, String> {
    use fallible_iterator::FallibleIterator;

    let mut value = None;

    for message in messages {
        match message {
            backend::Message::ErrorResponse(body) => {
                let code = body
                    .fields()
                    .find(|field: &backend::ErrorField<'_>| Ok(field.type_() == b'C'))
                    .unwrap()
                    .unwrap();

                return Err(std::str::from_utf8(code.value_bytes()).unwrap().to_owned());
            }
            backend::Message::DataRow(row) => {
                let range = row.ranges().next().unwrap().unwrap().unwrap();

                value = Some(std::str::from_utf8(&row.buffer()[range]).unwrap());
            }
            backend::Message::CommandComplete(_) => return Ok(value.expect("missing DataRow")),
            _ => {}
        }
    }

    panic!("expected CommandComplete or ErrorResponse");
}

async fn execute_bound_portal(stream: &mut TcpStream, mut out: BytesMut) -> Vec<backend::Message> {
    frontend::describe(b'P', "", &mut out).unwrap();
    frontend::execute("", 0, &mut out).unwrap();
    frontend::sync(&mut out);

    exchange(stream, out).await
}

#[tokio::test]
async fn regclass_text_bind_resolves_relation_names() {
    let mut stream = raw_connect(pg_server().await).await;

    for oids in [&[Type::TEXT.oid()][..], &[Type::VARCHAR.oid()], &[], &[0]] {
        for cast in ["CAST($1 AS REGCLASS)", "$1::regclass"] {
            let sql = format!("SELECT relname FROM pg_catalog.pg_class WHERE oid = {cast}");
            let out = parse_and_bind(&sql, oids, &[0], &[b"pg_catalog.pg_constraint"]);
            let messages = execute_bound_portal(&mut stream, out).await;

            assert_eq!(
                single_text_result(&messages),
                Ok("pg_constraint"),
                "{cast} {oids:?}"
            );
        }
    }
}

#[tokio::test]
async fn regclass_and_bigint_text_inputs_are_decoded_independently() {
    let mut stream = raw_connect(pg_server().await).await;
    let sql = "SELECT $2::bigint FROM pg_catalog.pg_class WHERE oid = $1::regclass";

    for name_type in [Type::TEXT.oid(), 0] {
        // Reuse the connection after Sync to check recovery from invalid integers.
        for (input, expected) in [
            ("7", Ok("7")),
            ("1.5", Err("22P02")),
            ("abc", Err("22P02")),
            ("9223372036854775808", Err("22003")),
            ("42", Ok("42")),
        ] {
            let out = parse_and_bind(
                sql,
                &[name_type, 0],
                &[0],
                &[b"pg_catalog.pg_constraint", input.as_bytes()],
            );
            let messages = execute_bound_portal(&mut stream, out).await;

            assert_eq!(
                single_text_result(&messages),
                expected.map_err(str::to_owned),
                "name type {name_type}, bigint input {input}"
            );
        }
    }
}

#[tokio::test]
async fn runtime_describe_portal_matches_execute() {
    let mut stream = raw_connect(pg_server().await).await;

    for format in [0, 1] {
        let out = parse_and_bind_with_result_formats(
            "SELECT state FROM system.runtime.queries WHERE state = $1",
            &[0],
            &[0],
            &[b"RUNNING"],
            &[format],
        );

        let (formats, cells) = portal_result(&mut stream, out).await.unwrap();

        assert_eq!(formats, [format]);
        assert_eq!(cells, [Some(b"RUNNING".to_vec())]);
    }

    let sql = "SELECT missing FROM system.runtime.queries";
    let mut out = parse_and_bind(sql, &[], &[], &[]);
    frontend::describe(b'P', "", &mut out).unwrap();
    frontend::sync(&mut out);

    let messages = exchange(&mut stream, out).await;

    assert_eq!(single_text_result(&messages), Err("42703".to_owned()));
}

#[tokio::test]
async fn sqlalchemy_pk_reflection_binds_regclass_with_binary_integers() {
    let _counter = crate::support::FALLBACK_COUNTER.lock().await;
    let before = arneb_common::metrics::pg_catalog_fallbacks();
    let mut stream = raw_connect(pg_server().await).await;

    let mut query = BytesMut::new();
    frontend::query(
        "SELECT oid FROM pg_class WHERE relname = 'nation'",
        &mut query,
    )
    .unwrap();
    let rows = exchange(&mut stream, query).await;
    let nation_oid: i32 = single_text_result(&rows).unwrap().parse().unwrap();

    // psycopg reuses the same OID parameter in both IN clauses.
    let sql = include_str!("../data/sqlalchemy_reflection/pk_psycopg.sql")
        .replace("indkey, 1::INTEGER", "indkey, $1::INTEGER")
        .replace("'pg_catalog.pg_constraint'", "$2")
        .replace("'p'::VARCHAR", "$3::VARCHAR")
        .replace("1778988401", "$4");

    let out = parse_and_bind(
        &sql,
        &[Type::INT2.oid(), 0, 0, Type::INT4.oid()],
        &[1, 0, 0, 1],
        &[
            &1i16.to_be_bytes(),
            b"pg_catalog.pg_constraint",
            b"p",
            &nation_oid.to_be_bytes(),
        ],
    );
    let (formats, cells) = portal_result(&mut stream, out).await.unwrap();

    assert_eq!(formats, [0; 6]);
    assert!(cells.is_empty(), "nation has no primary key");
    assert_eq!(arneb_common::metrics::pg_catalog_fallbacks(), before);
}

#[tokio::test]
async fn unspecified_text_preserves_numeric_looking_strings() {
    let mut stream = raw_connect(pg_server().await).await;

    for (sql, input, expected) in [
        ("SELECT $1", "01", "01"),
        ("SELECT $1 || 'x'", "007", "007x"),
        ("SELECT $1::VARCHAR", "+1.00e2", "+1.00e2"),
        (
            "SELECT code FROM (VALUES ('017'), ('17')) AS t(code) WHERE code = $1",
            "017",
            "017",
        ),
    ] {
        for oids in [&[][..], &[0], &[Type::UNKNOWN.oid()]] {
            let out = parse_and_bind(sql, oids, &[0], &[input.as_bytes()]);
            let messages = execute_bound_portal(&mut stream, out).await;

            assert_eq!(
                single_text_result(&messages),
                Ok(expected),
                "{sql} {oids:?}"
            );
        }
    }
}

#[tokio::test]
async fn unspecified_numeric_text_uses_expression_context() {
    let mut stream = raw_connect(pg_server().await).await;
    let two: &[&[u8]] = &[b"1", b"3"];
    let one: &[&[u8]] = &[b"1"];

    for (sql, params, expected) in [
        (
            "SELECT count(*) FROM (VALUES (1),(2),(3)) t(id) WHERE id IN ($1,$2)",
            two,
            "2",
        ),
        (
            "SELECT count(*) FROM (VALUES (1),(2),(3)) t(id) WHERE id BETWEEN $1 AND $2",
            two,
            "3",
        ),
        (
            "SELECT $1 IN (id, qty) FROM (VALUES (1,2)) t(id, qty)",
            one,
            "t",
        ),
        (
            "SELECT $1 BETWEEN id AND 3 FROM (VALUES (1)) t(id)",
            one,
            "t",
        ),
        (
            "SELECT CASE id WHEN $1 THEN 42 ELSE 0 END FROM (VALUES (1)) t(id)",
            one,
            "42",
        ),
        (
            "SELECT sum(id) FROM (SELECT 2 AS id UNION ALL SELECT $1) t",
            one,
            "3",
        ),
        ("SELECT 1 INTERSECT SELECT $1", one, "1"),
        ("SELECT sum(id) FROM (VALUES ($1), (2)) t(id)", one, "3"),
        (
            "SELECT greatest(i, $1) FROM typed WHERE i IS NOT NULL",
            one,
            "70000",
        ),
        (
            "SELECT least(n, $1) FROM typed WHERE n IS NOT NULL",
            one,
            "-123.45",
        ),
        (
            "SELECT coalesce(price, $1) FROM (SELECT CAST(NULL AS DECIMAL(12,2)) AS price) t",
            &[b"9.999"],
            "9.999",
        ),
        (
            "SELECT id = ANY(ARRAY[$1,3]) FROM (VALUES (1)) t(id)",
            one,
            "t",
        ),
        ("SELECT $1 + $2", two, "4"),
        ("SELECT $1 IN ($2) AND $1 = 1", two, "f"),
        ("SELECT $1 = 1 AND $1 IN ($2)", two, "f"),
        ("SELECT 1 = ANY(ARRAY[$1, $2])", two, "t"),
        ("SELECT $1 IN ($2) AND -$1 < 0", &[b"1.5", b"1.5"], "t"),
        ("SELECT $1 + $2", &[b"1.25", b"2.50"], "3.75"),
        ("SELECT -$1", &[b"0.125"], "-0.125"),
        ("SELECT -$1", one, "-1"),
        ("SELECT (ARRAY[10,20])[$1]", one, "10"),
    ] {
        let out = parse_and_bind(sql, &[], &[0], params);
        let messages = execute_bound_portal(&mut stream, out).await;

        assert_eq!(single_text_result(&messages), Ok(expected), "{sql}");
    }
}

#[tokio::test]
async fn partially_declared_parameters_use_the_known_operand_type() {
    let mut stream = raw_connect(pg_server().await).await;
    let int4 = Type::INT4.oid();

    for oids in [&[int4][..], &[int4, 0], &[0, int4], &[int4, int4]] {
        let out = parse_and_bind("SELECT $1 IN ($2)", oids, &[0], &[b"1", b"1"]);
        let messages = execute_bound_portal(&mut stream, out).await;

        assert_eq!(single_text_result(&messages), Ok("t"), "{oids:?}");
    }
}

#[tokio::test]
async fn inferred_integer_operand_rejects_fractional_text() {
    let mut stream = raw_connect(pg_server().await).await;
    let int4 = Type::INT4.oid();

    for oids in [[int4, 0], [int4, int4]] {
        let out = parse_and_bind("SELECT $1 + $2", &oids, &[0], &[b"1", b"1.5"]);
        let messages = execute_bound_portal(&mut stream, out).await;

        assert_eq!(
            single_text_result(&messages),
            Err("22P02".to_owned()),
            "{oids:?}"
        );
    }
}

#[tokio::test]
async fn inferred_numeric_text_matches_explicit_parameter_types() {
    let mut stream = raw_connect(pg_server().await).await;
    let digits = "12345678901234567890123456789012345678";

    for (cast, ty, value, expected) in [
        (
            "NUMERIC(38,4)",
            Type::NUMERIC,
            "1.234567890123456e+15",
            Ok("1234567890123456.0000"),
        ),
        ("NUMERIC(38,0)", Type::NUMERIC, digits, Ok(digits)),
        ("INTEGER", Type::INT4, "1.8", Err("22P02")),
        ("SMALLINT", Type::INT2, "1.5", Err("22P02")),
        ("BIGINT", Type::INT8, "9223372036854775808", Err("22003")),
    ] {
        let sql = format!("SELECT $1::{cast}");

        for oids in [&[][..], &[0], &[ty.oid()]] {
            let out = parse_and_bind(&sql, oids, &[0], &[value.as_bytes()]);
            let messages = execute_bound_portal(&mut stream, out).await;

            assert_eq!(
                single_text_result(&messages),
                expected.map_err(str::to_owned),
                "{cast} {oids:?}"
            );
        }
    }
}

#[tokio::test]
async fn declared_text_inputs_are_checked_before_sql_coercion() {
    let mut stream = raw_connect(pg_server().await).await;

    for (ty, input, expected) in [
        (Type::INT4, "1.5", Err("22P02")),
        (Type::INT2, "32768", Err("22003")),
        (Type::INT8, "9223372036854775808", Err("22003")),
        (Type::BOOL, "foo", Err("22P02")),
        (Type::NUMERIC, "foo", Err("22P02")),
        (Type::NUMERIC, "1.2.3", Err("22P02")),
        (Type::NUMERIC, "1e38", Err("22003")),
        (
            Type::NUMERIC,
            "12345678901234567890123456789012345678",
            Ok("12345678901234567890123456789012345678"),
        ),
        (Type::NUMERIC, "-001.2300", Ok("-1.2300")),
        (Type::NUMERIC, "1e-20", Ok("0.00000000000000000001")),
        (Type::NUMERIC, "1.2e+3", Ok("1200")),
        (Type::INT4, " +42 ", Ok("42")),
    ] {
        let mut out = parse_and_bind("SELECT $1 AS v", &[ty.oid()], &[0], &[input.as_bytes()]);

        frontend::execute("", 0, &mut out).unwrap();
        frontend::sync(&mut out);

        let messages = exchange(&mut stream, out).await;

        assert_eq!(
            single_text_result(&messages),
            expected.map_err(str::to_owned),
            "{ty} input {input}"
        );
    }
}

#[tokio::test]
async fn invalid_formats_fail_at_bind_for_parameters_and_execute_for_results() {
    use backend::Message::*;

    let mut stream = raw_connect(pg_server().await).await;

    for formats in [&[2][..], &[0, -1]] {
        let messages = bind_only(&mut stream, "SELECT $1, $2", formats, &[b"1", b"2"]).await;

        assert!(matches!(
            messages.as_slice(),
            [ParseComplete, ErrorResponse(_), ReadyForQuery(_)]
        ));
        assert_eq!(single_text_result(&messages).unwrap_err(), "22023");

        let out = parse_and_bind_with_result_formats("SELECT 1, 2", &[], &[], &[], formats);
        let messages = execute_bound_portal(&mut stream, out).await;

        assert!(matches!(
            messages.as_slice(),
            [
                ParseComplete,
                BindComplete,
                RowDescription(_),
                ErrorResponse(_),
                ReadyForQuery(_)
            ]
        ));
        assert_eq!(single_text_result(&messages).unwrap_err(), "22023");

        let (_, row) = bound_query(&mut stream, "SELECT 1", &[0]).await.unwrap();

        assert_eq!(row, [Some(b"1".to_vec())]);
    }
}

#[tokio::test]
async fn bind_rejects_missing_and_extra_parameters_before_execution() {
    use fallible_iterator::FallibleIterator;

    let mut stream = raw_connect(pg_server().await).await;

    for (sql, formats, values) in [
        ("SELECT $1", &[][..], &[][..]),
        ("SELECT 1", &[], &[b"1".as_slice()][..]),
        ("SELECT $1", &[], &[b"1".as_slice(), b"2".as_slice()]),
        ("SELECT $1, $1, $2", &[0], &[b"1".as_slice()]),
        ("SELECT $1", &[0, 1], &[b"1".as_slice()]),
        ("", &[], &[b"1".as_slice()]),
    ] {
        let messages = bind_only(&mut stream, sql, formats, values).await;

        assert!(!messages
            .iter()
            .any(|m| matches!(m, backend::Message::BindComplete)));

        let error = messages
            .iter()
            .find_map(|m| match m {
                backend::Message::ErrorResponse(body) => Some(body),
                _ => None,
            })
            .expect("Bind must reject the request before Execute");

        let code = error
            .fields()
            .find(|field| Ok(field.type_() == b'C'))
            .unwrap()
            .unwrap();

        assert_eq!(code.value_bytes(), b"08P01", "{sql}");
    }

    let messages = bind_only(&mut stream, "SELECT $1, $1, '$2'", &[0], &[b"ok"]).await;

    assert!(messages
        .iter()
        .any(|m| matches!(m, backend::Message::BindComplete)));

    let (_, row) = bound_query(&mut stream, "SELECT 1", &[0]).await.unwrap();

    assert_eq!(row, [Some(b"1".to_vec())]);
}

/// Parse + Bind (`result_formats`) + Describe portal + Execute + Sync of
/// `sql`: the RowDescription format codes and the first DataRow's cells.
async fn bound_query(
    stream: &mut TcpStream,
    sql: &str,
    result_formats: &[i16],
) -> Result<(Vec<i16>, Vec<Option<Vec<u8>>>), String> {
    let out = parse_and_bind_with_result_formats(sql, &[], &[], &[], result_formats);

    portal_result(stream, out).await
}

async fn portal_result(
    stream: &mut TcpStream,
    out: BytesMut,
) -> Result<(Vec<i16>, Vec<Option<Vec<u8>>>), String> {
    use fallible_iterator::FallibleIterator;

    let mut formats = None;
    let mut cells = None;

    for message in execute_bound_portal(stream, out).await {
        match message {
            backend::Message::ErrorResponse(body) => {
                let fields: Vec<_> = body.fields().collect().unwrap();
                let code = fields
                    .iter()
                    .find(|f: &&backend::ErrorField<'_>| f.type_() == b'C')
                    .unwrap();
                let msg = fields
                    .iter()
                    .find(|f: &&backend::ErrorField<'_>| f.type_() == b'M')
                    .unwrap();

                return Err(format!(
                    "{} {}",
                    String::from_utf8_lossy(code.value_bytes()),
                    String::from_utf8_lossy(msg.value_bytes())
                ));
            }
            backend::Message::RowDescription(body) => {
                formats = Some(
                    body.fields()
                        .map(|f: backend::Field<'_>| Ok(f.format()))
                        .collect::<Vec<_>>()
                        .unwrap(),
                );
            }
            backend::Message::DataRow(body) if cells.is_none() => {
                let buf = body.buffer();
                cells = Some(
                    body.ranges()
                        .map(|range: Option<std::ops::Range<usize>>| {
                            Ok(range.map(|r: std::ops::Range<usize>| buf[r].to_vec()))
                        })
                        .collect::<Vec<_>>()
                        .unwrap(),
                );
            }
            backend::Message::CommandComplete(_) => {
                return Ok((
                    formats.expect("missing RowDescription"),
                    cells.unwrap_or_default(),
                ));
            }
            _ => {}
        }
    }

    panic!("expected CommandComplete or ErrorResponse");
}

#[tokio::test]
async fn mixed_formats_per_column() {
    let mut stream = raw_connect(pg_server().await).await;
    let (formats, cells) = bound_query(&mut stream, "SELECT l, l FROM typed WHERE s = -7", &[0, 1])
        .await
        .unwrap();
    assert_eq!(formats, vec![0, 1]);
    assert_eq!(cells[0].as_deref(), Some(&b"1099511627776"[..]));
    assert_eq!(cells[1].as_deref(), Some(&(1i64 << 40).to_be_bytes()[..]));

    // One code applies to every column; none means text.
    let (formats, cells) = bound_query(&mut stream, "SELECT i, t FROM typed WHERE s = -7", &[1])
        .await
        .unwrap();
    assert_eq!(formats, vec![1, 1]);
    assert_eq!(cells[0].as_deref(), Some(&70_000i32.to_be_bytes()[..]));
    assert_eq!(cells[1].as_deref(), Some("héllo".as_bytes()));
    let (formats, cells) = bound_query(&mut stream, "SELECT i, t FROM typed WHERE s = -7", &[])
        .await
        .unwrap();
    assert_eq!(formats, vec![0, 0]);
    assert_eq!(cells[0].as_deref(), Some(&b"70000"[..]));

    // A format count that is neither 0, 1 nor the column count is refused.
    let err = bound_query(&mut stream, "SELECT i, t, l FROM typed", &[0, 1])
        .await
        .unwrap_err();
    assert!(err.starts_with("08P01"), "{err}");
}

#[tokio::test]
async fn simple_query_stays_text() {
    let client = connect(pg_server().await).await;
    let row = single_row(
        &client,
        "SELECT l, n, dt, ts, la, b FROM typed WHERE s = -7",
    )
    .await;
    let cells: Vec<_> = (0..row.len()).map(|i: usize| row.get(i).unwrap()).collect();

    assert_eq!(
        cells,
        vec![
            "1099511627776",
            "-123.45",
            "2024-03-09",
            "2024-03-09 13:45:07.123456",
            "{1,NULL,-3}",
            "t"
        ]
    );
}

/// `bytea` in text is `\x` and hexadecimal digits. Without the `\x` a client
/// takes the digits themselves for the bytes, in PostgreSQL's old escape
/// format, and reads `616263` for `abc`.
#[tokio::test]
async fn bytea_in_text_has_the_hex_prefix() {
    let port = pg_server().await;
    let client = connect(port).await;
    let sql = "SELECT \"by\", CAST('' AS VARBINARY), CAST('abc' AS VARBINARY), \
               ARRAY[CAST('ab' AS VARBINARY), NULL] FROM typed WHERE s = -7";
    let text = [r"\x00ff6162", r"\x", r"\x616263", r#"{"\\x6162",NULL}"#];

    let row = single_row(&client, sql).await;
    let cells: Vec<_> = (0..row.len()).map(|i: usize| row.get(i).unwrap()).collect();
    assert_eq!(cells, text);

    let mut stream = raw_connect(port).await;
    let (formats, cells) = bound_query(&mut stream, sql, &[0]).await.unwrap();
    assert_eq!(formats, vec![0; 4]);
    let cells: Vec<_> = cells
        .into_iter()
        .map(|c| String::from_utf8(c.unwrap()).unwrap())
        .collect();
    assert_eq!(cells, text);

    // The binary format has the bytes, and NULL stays NULL in both.
    let (_, cells) = bound_query(&mut stream, "SELECT \"by\" FROM typed WHERE s = -7", &[1])
        .await
        .unwrap();
    assert_eq!(cells, [Some(b"\x00\xffab".to_vec())]);
    for format in [0, 1] {
        let sql = "SELECT \"by\" FROM typed WHERE s IS NULL";
        let (_, cells) = bound_query(&mut stream, sql, &[format]).await.unwrap();
        assert_eq!(cells, [None]);
    }
}

/// A struct column is `json`, whose binary format is its text.
#[tokio::test]
async fn struct_columns_go_as_json_in_both_formats() {
    let port = pg_server().await;
    let client = connect(port).await;
    let row = single_row(&client, "SELECT p FROM composite").await;

    assert_eq!(row.get(0), Some(r#"{"x":1,"n":"a"}"#));

    let mut stream = raw_connect(port).await;
    for format in [0, 1] {
        let (formats, cells) = bound_query(&mut stream, "SELECT p FROM composite", &[format])
            .await
            .unwrap();
        assert_eq!(formats, vec![format]);
        assert_eq!(cells[0].as_deref(), Some(&br#"{"x":1,"n":"a"}"#[..]));
    }
}

fn captured_statement(pred: impl Fn(&str) -> bool) -> String {
    std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/superpowers/specs/2026-11-21-g6-stage-2b2/metabase-captured.sql"
    ))
    .unwrap()
    .split("\n;;;;\n")
    .map(str::trim)
    .find(|s| pred(s))
    .unwrap()
    .to_string()
}

/// Decodes `row[col]` by its described type, so a cell whose bytes do not
/// match the type fails.
fn decode_cell(row: &tokio_postgres::Row, col: usize) -> Option<String> {
    let ty = row.columns()[col].type_().clone();
    let cell = match ty {
        Type::BOOL => row
            .try_get::<_, Option<bool>>(col)
            .map(|v| v.map(|b| b.to_string())),
        Type::INT2 => row
            .try_get::<_, Option<i16>>(col)
            .map(|v| v.map(|i| i.to_string())),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(col)
            .map(|v| v.map(|i| i.to_string())),
        Type::INT8 => row
            .try_get::<_, Option<i64>>(col)
            .map(|v| v.map(|i| i.to_string())),
        Type::TEXT | Type::VARCHAR | Type::NAME | Type::BPCHAR => {
            row.try_get::<_, Option<String>>(col)
        }
        other => panic!("column {col}: unexpected type {other}"),
    };
    cell.unwrap_or_else(|e| panic!("column {col} ({ty}): {e}"))
}

/// Metabase's sync-fields statement (`"information_schema"."columns"` joined
/// to the primary keys, `UNION ALL` materialized views) from
/// `metabase-captured.sql`: pgJDBC asks for binary results from a prepared
/// statement's 5th execution on, so six executions cover both formats.
/// Every cell decodes by its described type each time.
#[tokio::test]
async fn metabase_sync_fields_query_survives_binary_executions() {
    let sql = captured_statement(|s| {
        s.contains(r#"FROM "information_schema"."columns" AS "c""#) && s.contains("IN ('default')")
    });
    let client = connect(pg_server().await).await;
    let stmt = client.prepare(&sql).await.unwrap();
    for _ in 0..6 {
        let rows = client.query(&stmt, &[]).await.unwrap();
        let decoded: Vec<Vec<Option<String>>> = rows
            .iter()
            .map(|row| (0..row.len()).map(|col| decode_cell(row, col)).collect())
            .collect();
        let col = |name: &str| {
            rows[0]
                .columns()
                .iter()
                .position(|c| c.name() == name)
                .unwrap()
        };
        let (table, column, position) = (col("table-name"), col("name"), col("database-position"));
        let mut nation: Vec<_> = decoded
            .iter()
            .filter(|r| r[table].as_deref() == Some("nation"))
            .map(|r| (r[column].clone().unwrap(), r[position].clone().unwrap()))
            .collect();
        nation.sort();
        assert_eq!(
            nation,
            [
                ("n_name".to_string(), "1".to_string()),
                ("n_nationkey".to_string(), "0".to_string())
            ]
        );
    }
}

/// pgJDBC's `getPrimaryKeys` statement (`result.TABLE_CAT`), whose
/// composites stay inside the subquery: it executes 6 times with binary
/// results requested. The memory tables have no primary keys, so it returns
/// no rows; the row decoding is covered above.
#[tokio::test]
async fn metabase_primary_key_query_executes_in_binary() {
    let sql = captured_statement(|s| {
        s.contains("result.TABLE_CAT") && s.contains("ct.relname = 'nation'")
    });
    let client = connect(pg_server().await).await;
    let stmt = client.prepare(&sql).await.unwrap();
    for _ in 0..6 {
        assert!(client.query(&stmt, &[]).await.unwrap().is_empty());
    }
}

/// A statement with rows, executed 6 times in binary, decodes each time.
#[tokio::test]
async fn prepared_rows_survive_binary_executions() {
    let client = connect(pg_server().await).await;
    let stmt = client
        .prepare("SELECT n_nationkey, n_name FROM nation ORDER BY n_nationkey")
        .await
        .unwrap();
    for _ in 0..6 {
        let rows = client.query(&stmt, &[]).await.unwrap();
        assert_eq!(rows[1].get::<_, i32>(0), 1);
        assert_eq!(rows[1].get::<_, String>(1), "ARGENTINA");
    }
}

/// A statement with placeholders is described before its parameters are
/// bound: `$1 + 1` is described as `text` but executes as `int8`. Binary
/// results follow the described types, which the client decodes by.
#[tokio::test]
async fn parameterized_binary_results_follow_the_described_types() {
    let client = connect(pg_server().await).await;
    let stmt = client
        .prepare("SELECT $1 + 1 AS v, l + $1 AS w, t FROM typed WHERE s = -7")
        .await
        .unwrap();
    let described: Vec<Type> = stmt.columns().iter().map(|c| c.type_().clone()).collect();
    assert_eq!(described, vec![Type::TEXT, Type::TEXT, Type::VARCHAR]);
    for _ in 0..2 {
        let row = client.query_one(&stmt, &[&5i64]).await.unwrap();
        assert_eq!(row.get::<_, String>("v"), "6");
        assert_eq!(row.get::<_, String>("w"), "1099511627781");
        assert_eq!(row.get::<_, String>("t"), "héllo");
    }
    let row = client
        .query_one("SELECT i FROM typed WHERE i = $1", &[&70_000i32])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i32>(0), 70_000);
}
