//! Array, map and struct columns: reaching into the values, what clients
//! receive, and the refusal of maps as keys.

use std::sync::Arc;

use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType, TimeUnit};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};

fn table(columns: Vec<(&str, DataType)>, rows: &str) -> Arc<MemoryTable> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, t)| Field::new(*name, ArrowDataType::from(t.clone()), true))
        .collect();
    let batches = arrow_json::ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .build(rows.as_bytes())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let columns = columns
        .into_iter()
        .map(|(name, data_type)| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        })
        .collect();
    Arc::new(MemoryTable::new(columns, batches))
}

fn row_type(fields: &[(&str, DataType)]) -> DataType {
    DataType::Struct(
        fields
            .iter()
            .map(|(n, t)| (n.to_string(), t.clone()))
            .collect(),
    )
}

fn list(t: DataType) -> DataType {
    DataType::List(Box::new(t))
}

fn map(k: DataType, v: DataType) -> DataType {
    DataType::Map(Box::new(k), Box::new(v))
}

async fn connect() -> tokio_postgres::Client {
    use DataType::{Boolean, Date32, Float64, Int32, Int64, Utf8};
    let addr = row_type(&[
        ("City", Utf8),
        ("geo", row_type(&[("lat", Float64), ("tags", list(Utf8))])),
    ]);
    let schema = Arc::new(MemorySchema::new());
    schema.register_table(
        "t",
        table(
            vec![
                ("id", Int64),
                ("tags", list(Utf8)),
                ("attrs", map(Utf8, Int64)),
                ("codes", map(Int32, Utf8)),
                ("addr", addr.clone()),
                ("items", list(row_type(&[("sku", Utf8), ("qty", Int32)]))),
                ("deep", list(list(Int32))),
            ],
            r#"
{"id":1,"tags":["a","b"],"attrs":{"x":1,"y":2},"codes":{"1":"one","2":"two"},"addr":{"City":"TPE","geo":{"lat":25.5,"tags":["n"]}},"items":[{"sku":"s1","qty":1},{"sku":"s\"2","qty":null}],"deep":[[1,2],[3]]}
{"id":2,"tags":[],"attrs":{},"codes":{},"addr":{"City":null,"geo":null},"items":[],"deep":[[]]}
{"id":3}
{"id":4,"tags":[null],"attrs":{"y":null,"x":4},"codes":{"2":"zwei"},"addr":{"City":"KHH","geo":{"lat":null,"tags":null}},"items":[null],"deep":[null]}
"#,
        ),
    );
    // A table with the name of a struct column, and names that differ only
    // in case.
    schema.register_table(
        "addr",
        table(vec![("city", Utf8)], r#"{"city":"from the table"}"#),
    );
    schema.register_table(
        "cases",
        table(
            vec![("s", row_type(&[("a", Int32), ("A", Int32), ("b", Int32)]))],
            r#"{"s":{"a":1,"A":2,"b":3}}"#,
        ),
    );
    schema.register_table(
        "scalars",
        table(
            vec![(
                "s",
                row_type(&[
                    ("b", Boolean),
                    ("d", Date32),
                    (
                        "m",
                        DataType::Decimal128 {
                            precision: 38,
                            scale: 2,
                        },
                    ),
                    (
                        "ts",
                        DataType::Timestamp {
                            unit: TimeUnit::Microsecond,
                            timezone: None,
                        },
                    ),
                    (
                        "tz",
                        DataType::Timestamp {
                            unit: TimeUnit::Microsecond,
                            timezone: Some("UTC".into()),
                        },
                    ),
                    ("f", Float64),
                ]),
            )],
            r#"{"s":{"b":true,"d":"2024-03-09","m":"123456789012345678901234567890.50","ts":"2024-03-09T01:02:03.5","tz":"2024-03-09T01:02:03Z","f":"NaN"}}"#,
        ),
    );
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
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=smoke dbname=file"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    client
}

/// The rows, each as its cells joined by `|`, NULL as `~`.
async fn rows(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()));
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("~"))
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            _ => None,
        })
        .collect()
}

async fn error(client: &tokio_postgres::Client, sql: &str) -> String {
    let e = client.simple_query(sql).await.expect_err(sql);
    e.as_db_error().expect("db error").message().to_string()
}

#[tokio::test]
async fn a_dotted_name_reaches_struct_fields() {
    let c = connect().await;
    let expected = ["1|TPE|25.5", "2|~|~", "3|~|~", "4|KHH|~"];
    for fields in [
        "addr.city, addr.geo.lat",
        "t.addr.City, t.addr.geo.lat",
        "(addr).city, (addr).geo.lat",
        "\"default\".t.addr.city, \"default\".t.addr.geo.lat",
        "file.\"default\".t.addr.city, file.\"default\".t.addr.geo.lat",
    ] {
        let sql = format!("SELECT id, {fields} FROM t ORDER BY id");
        assert_eq!(rows(&c, &sql).await, expected, "{sql}");
    }
    assert_eq!(
        rows(
            &c,
            "SELECT addr.geo.tags[1], items[1].sku FROM t WHERE addr.city = 'TPE'"
        )
        .await,
        ["n|s1"]
    );
    // In every clause.
    assert_eq!(
        rows(
            &c,
            "SELECT addr.city, count(*) FROM t WHERE addr.city IS NOT NULL \
             GROUP BY addr.city HAVING max(addr.geo.lat) IS NULL OR addr.city > 'A' \
             ORDER BY addr.city DESC"
        )
        .await,
        ["TPE|1", "KHH|1"]
    );
    assert_eq!(
        rows(
            &c,
            "SELECT a.id, b.id FROM t a JOIN t b ON a.addr.city = b.addr.city ORDER BY a.addr.city"
        )
        .await,
        ["4|4", "1|1"]
    );
}

/// The names before a subscript may include the table, as without one.
#[tokio::test]
async fn a_subscript_follows_a_qualified_column() {
    let c = connect().await;
    let columns = "tags[1], attrs['x'], items[1].sku, addr.geo.tags[1]";
    for prefix in ["", "t.", "\"default\".t.", "file.\"default\".t."] {
        let columns: Vec<_> = columns
            .split(", ")
            .map(|c| format!("{prefix}{c}"))
            .collect();
        let sql = format!("SELECT {} FROM t WHERE id = 1", columns.join(", "));
        assert_eq!(rows(&c, &sql).await, ["a|1|s1|n"], "{sql}");
    }
    // In a join, a grouping key and a correlated subquery.
    let sql = "SELECT a.tags[1], count(*) FROM t a JOIN t b ON a.attrs['x'] = b.attrs['x'] \
               WHERE a.tags[1] IS NOT NULL GROUP BY a.tags[1]";
    assert_eq!(rows(&c, sql).await, ["a|1"]);
    let sql = "SELECT id FROM t o WHERE EXISTS \
               (SELECT 1 FROM t i WHERE i.id = o.id AND i.attrs['x'] > 1)";
    assert_eq!(rows(&c, sql).await, ["4"]);
    // A column of the table `addr` comes before the field, as without a subscript.
    let message = error(&c, "SELECT addr.city[1] FROM t, addr").await;
    assert!(message.contains("not an array or a map"), "{message}");
    let message = error(&c, "SELECT t.nope[1] FROM t").await;
    assert!(message.contains("nope"), "{message}");
}

#[tokio::test]
async fn a_column_comes_before_a_struct_field() {
    let c = connect().await;
    assert_eq!(
        rows(&c, "SELECT addr.city FROM t, addr WHERE id = 1").await,
        ["from the table"]
    );
    assert_eq!(
        rows(&c, "SELECT t.addr.city FROM t, addr WHERE id = 1").await,
        ["TPE"]
    );
    assert_eq!(rows(&c, "SELECT s.a, s.A, s.B FROM cases").await, ["1|2|3"]);
    let message = error(&c, "SELECT s.x FROM cases").await;
    assert!(message.contains("\"x\" not found"), "{message}");
    // Not a struct: the name as written is what is missing.
    let message = error(&c, "SELECT id.x FROM t").await;
    assert!(message.contains("id.x"), "{message}");
}

#[tokio::test]
async fn correlated_subqueries_read_struct_fields() {
    let c = connect().await;
    assert_eq!(
        rows(
            &c,
            "SELECT id FROM t o WHERE EXISTS \
             (SELECT 1 FROM t i WHERE i.addr.city = o.addr.city AND i.id > 1)"
        )
        .await,
        ["4"]
    );
    assert_eq!(
        rows(
            &c,
            "SELECT id, (SELECT i.addr.city FROM t i WHERE i.id = o.id) FROM t o ORDER BY id"
        )
        .await,
        ["1|TPE", "2|~", "3|~", "4|KHH"]
    );
    assert_eq!(
        rows(
            &c,
            "SELECT id FROM t o WHERE id = \
             (SELECT max(i.id) FROM t i WHERE i.addr.city = o.addr.city) ORDER BY id"
        )
        .await,
        ["1", "4"]
    );
}

#[tokio::test]
async fn a_map_subscript_is_the_value_or_null() {
    let c = connect().await;
    assert_eq!(
        rows(&c, "SELECT attrs['x'], attrs['y'], attrs['z'], codes[2], codes[3000000000], attrs[NULL] FROM t ORDER BY id").await,
        ["1|2|~|two|~|~", "~|~|~|~|~|~", "~|~|~|~|~|~", "4|~|~|zwei|~|~"]
    );
    // A key of each row, on part of the rows.
    assert_eq!(
        rows(&c, "SELECT codes[id - 2] FROM t WHERE id > 1 ORDER BY id").await,
        ["~", "~", "zwei"]
    );
    let row = c
        .query_one("SELECT attrs[$1] FROM t WHERE id = 1", &[&"y"])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
    let message = error(&c, "SELECT attrs[DATE '2024-01-01'] FROM t").await;
    assert!(message.contains("keys of type"), "{message}");
    let message = error(&c, "SELECT id[1] FROM t").await;
    assert!(message.contains("not an array or a map"), "{message}");
}

#[tokio::test]
async fn nested_values_are_json() {
    let c = connect().await;
    assert_eq!(
        rows(
            &c,
            "SELECT tags, attrs, codes, addr, items, deep FROM t ORDER BY id"
        )
        .await,
        [
            r#"{a,b}|{"x":1,"y":2}|{"1":"one","2":"two"}|{"City":"TPE","geo":{"lat":25.5,"tags":["n"]}}|[{"sku":"s1","qty":1},{"sku":"s\"2","qty":null}]|[[1,2],[3]]"#,
            r#"{}|{}|{}|{"City":null,"geo":null}|[]|[[]]"#,
            "~|~|~|~|~|~",
            r#"{NULL}|{"y":null,"x":4}|{"2":"zwei"}|{"City":"KHH","geo":{"lat":null,"tags":null}}|[null]|[null]"#,
        ]
    );
    assert_eq!(
        rows(&c, "SELECT s FROM scalars").await,
        [
            r#"{"b":true,"d":"2024-03-09","m":123456789012345678901234567890.50,"ts":"2024-03-09T01:02:03.5","tz":"2024-03-09T01:02:03+00:00","f":"NaN"}"#
        ]
    );
    let statement = c
        .prepare("SELECT tags, attrs, addr, items, deep FROM t")
        .await
        .unwrap();
    let oids: Vec<u32> = statement
        .columns()
        .iter()
        .map(|c| c.type_().oid())
        .collect();
    assert_eq!(oids, [1015, 114, 114, 114, 114]);
    assert_eq!(
        rows(
            &c,
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 't' ORDER BY ordinal_position"
        )
        .await,
        [
            "id|bigint",
            "tags|ARRAY",
            "attrs|json",
            "codes|json",
            "addr|json",
            "items|json",
            "deep|json"
        ]
    );
}

#[tokio::test]
async fn maps_are_refused_as_keys() {
    let c = connect().await;
    for sql in [
        "SELECT attrs, count(*) FROM t GROUP BY attrs",
        "SELECT count(*) FROM t GROUP BY ARRAY[attrs]",
        "SELECT id, count(*) FROM t GROUP BY ROLLUP (id, attrs)",
        "SELECT DISTINCT attrs FROM t",
        "SELECT count(DISTINCT attrs) FROM t",
        "SELECT attrs FROM t UNION SELECT attrs FROM t",
        "SELECT attrs FROM t EXCEPT SELECT attrs FROM t",
        "SELECT attrs FROM t INTERSECT SELECT attrs FROM t",
        "SELECT id FROM t ORDER BY attrs",
        "SELECT row_number() OVER (PARTITION BY attrs ORDER BY id) FROM t",
        "SELECT row_number() OVER (ORDER BY attrs) FROM t",
    ] {
        let message = error(&c, sql).await;
        assert!(message.contains("contains a map"), "{sql}: {message}");
    }
    assert_eq!(
        rows(
            &c,
            "SELECT attrs['x'], count(*) FROM t GROUP BY attrs['x'] ORDER BY 1"
        )
        .await,
        ["1|1", "4|1", "~|2"]
    );
    assert_eq!(
        rows(
            &c,
            "SELECT count(*) FROM (SELECT attrs FROM t UNION ALL SELECT attrs FROM t) u"
        )
        .await,
        ["8"]
    );
    // Lists and structs still are keys.
    assert_eq!(
        rows(
            &c,
            "SELECT count(*) FROM (SELECT DISTINCT tags, addr FROM t) d"
        )
        .await,
        ["4"]
    );
}
