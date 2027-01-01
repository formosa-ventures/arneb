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

pub(super) async fn connect() -> tokio_postgres::Client {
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
pub(super) async fn rows(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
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

pub(super) async fn error(client: &tokio_postgres::Client, sql: &str) -> String {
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

/// Runs each query and compares its rows, in any order.
pub(super) async fn check(c: &tokio_postgres::Client, cases: &[(&str, &[&str])]) {
    for (sql, expected) in cases {
        let mut got = rows(c, sql).await;
        got.sort();
        let mut expected: Vec<String> = expected.iter().map(|r| r.to_string()).collect();
        expected.sort();
        assert_eq!(got, expected, "{sql}");
    }
}

#[tokio::test]
async fn unnest_in_from_makes_a_row_per_element() {
    let c = connect().await;
    let per_tag: &[&str] = &["1|a", "1|b", "4|~"];
    check(
        &c,
        &[
            (
                "SELECT id, tag FROM t CROSS JOIN UNNEST(tags) AS u(tag)",
                per_tag,
            ),
            ("SELECT id, tag FROM t, UNNEST(t.tags) AS u(tag)", per_tag),
            (
                "SELECT id, tag FROM t, LATERAL UNNEST(t.tags) AS u(tag)",
                per_tag,
            ),
            (
                "SELECT t.id, tag FROM t JOIN UNNEST(tags) AS u(tag) ON TRUE",
                per_tag,
            ),
            // The default names, as in PostgreSQL.
            ("SELECT id, unnest FROM t, UNNEST(tags)", per_tag),
            ("SELECT id, unnest.unnest FROM t, UNNEST(tags)", per_tag),
            ("SELECT id, tag FROM t, UNNEST(tags) tag", per_tag),
            // Without a column: one row of its own.
            ("SELECT * FROM UNNEST(ARRAY[3, 4]) AS u(x)", &["3", "4"]),
            (
                "SELECT id, x FROM t CROSS JOIN UNNEST(ARRAY[7, 8]) AS u(x) WHERE id < 3",
                &["1|7", "1|8", "2|7", "2|8"],
            ),
            (
                "SELECT id, x FROM t RIGHT JOIN UNNEST(ARRAY[4, 5]) AS u(x) ON id = x",
                &["4|4", "~|5"],
            ),
            (
                "SELECT x FROM UNNEST((SELECT array_agg(id) FROM t WHERE id > 2)) AS u(x)",
                &["3", "4"],
            ),
            ("SELECT count(*) FROM t, UNNEST(tags)", &["3"]),
            (
                "SELECT count(*) FROM UNNEST(ARRAY[1, 2], ARRAY[1, 2, 3])",
                &["3"],
            ),
            // Every row of UNNEST for `*`, and an array of arrays one level.
            (
                "SELECT * FROM (SELECT id, deep FROM t WHERE id = 1) s, UNNEST(deep) AS u(d)",
                &["1|[[1,2],[3]]|{1,2}", "1|[[1,2],[3]]|{3}"],
            ),
            (
                "SELECT id, x FROM t, UNNEST(deep) AS u(d), UNNEST(d) AS v(x)",
                &["1|1", "1|2", "1|3"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn unnest_reads_several_arrays_maps_and_structs() {
    let c = connect().await;
    check(
        &c,
        &[
            // The shorter argument ends in NULL.
            (
                "SELECT x, y FROM UNNEST(ARRAY[1, 2, 3], ARRAY['a']) AS u(x, y)",
                &["1|a", "2|~", "3|~"],
            ),
            (
                "SELECT id, sku, qty FROM t, UNNEST(items)",
                &["1|s1|1", "1|s\"2|~", "4|~|~"],
            ),
            (
                "SELECT id, u.s, q FROM t, UNNEST(items) AS u(s, q) WHERE q = 1",
                &["1|s1|1"],
            ),
            (
                "SELECT id, key, value FROM t, UNNEST(attrs)",
                &["1|x|1", "1|y|2", "4|y|~", "4|x|4"],
            ),
            (
                "SELECT id, k, sum(v) FROM t, UNNEST(attrs) AS u(k, v) WHERE k <> 'y' GROUP BY 1, 2",
                &["1|x|1", "4|x|4"],
            ),
            (
                "SELECT id, sku, k, tag FROM t, UNNEST(items, codes, tags) AS u(sku, qty, k, v, tag)",
                &["1|s1|1|a", "1|s\"2|2|b", "4|~|2|~"],
            ),
            (
                "SELECT map_keys(attrs), map_values(attrs) FROM t WHERE id < 4",
                &["{x,y}|{1,2}", "{}|{}", "~|~"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn unnest_counts_its_rows_with_ordinality() {
    let c = connect().await;
    check(
        &c,
        &[
            (
                "SELECT id, tag, n FROM t, UNNEST(tags) WITH ORDINALITY AS u(tag, n)",
                &["1|a|1", "1|b|2", "4|~|1"],
            ),
            (
                "SELECT x, ordinality FROM UNNEST(ARRAY['p', 'q']) WITH ORDINALITY AS x",
                &["p|1", "q|2"],
            ),
            (
                "SELECT id, sku, n FROM t, UNNEST(items, ARRAY[1, 2, 3]) WITH ORDINALITY \
                 AS u(sku, qty, y, n) WHERE id = 1",
                &["1|s1|1", "1|s\"2|2", "1|~|3"],
            ),
            (
                "SELECT id, n + 1 FROM t LEFT JOIN UNNEST(tags) WITH ORDINALITY AS u(tag, n) ON TRUE",
                &["1|2", "1|3", "2|~", "3|~", "4|2"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_left_join_keeps_rows_without_elements() {
    let c = connect().await;
    check(
        &c,
        &[
            (
                "SELECT id, tag FROM t LEFT JOIN UNNEST(tags) AS u(tag) ON TRUE",
                &["1|a", "1|b", "2|~", "3|~", "4|~"],
            ),
            (
                "SELECT id, k, v, sku FROM t LEFT JOIN UNNEST(attrs, items) AS u(k, v, sku, qty) ON TRUE",
                &["1|x|1|s1", "1|y|2|s\"2", "2|~|~|~", "3|~|~|~", "4|y|~|~", "4|x|4|~"],
            ),
            // A filter on the left table, and one on the elements.
            (
                "SELECT id, tag FROM t LEFT JOIN UNNEST(tags) AS u(tag) ON TRUE WHERE id >= 3",
                &["3|~", "4|~"],
            ),
            (
                "SELECT id FROM t LEFT JOIN UNNEST(tags) AS u(tag) ON TRUE WHERE tag IS NULL",
                &["2", "3", "4"],
            ),
            (
                "SELECT count(*) FROM t LEFT JOIN UNNEST(tags) ON TRUE",
                &["5"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn unnest_joins_with_other_tables() {
    let c = connect().await;
    check(
        &c,
        &[
            (
                "SELECT t.id, tag FROM t JOIN UNNEST(tags) AS u(tag) ON tag = 'b'",
                &["1|b"],
            ),
            (
                "SELECT t.id, k, o.id FROM t, UNNEST(attrs) AS u(k, v) JOIN t o ON o.id = u.v",
                &["1|x|1", "1|y|2", "4|x|4"],
            ),
            (
                "SELECT t.id, k, o.id FROM t, UNNEST(attrs) AS u(k, v) LEFT JOIN t o ON o.id = u.v",
                &["1|x|1", "1|y|2", "4|x|4", "4|y|~"],
            ),
            (
                "SELECT a.id, b.id, k FROM t a JOIN t b ON a.id = b.id CROSS JOIN UNNEST(b.attrs) AS u(k, v) \
                 WHERE a.id = 1 AND v > 1",
                &["1|1|y"],
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT v FROM t, UNNEST(attrs) AS u(k, v))",
                &["1", "2", "4"],
            ),
            (
                "SELECT id, row_number() OVER (PARTITION BY id ORDER BY tag DESC) FROM t, UNNEST(tags) AS u(tag)",
                &["1|1", "1|2", "4|1"],
            ),
        ],
    )
    .await;
}

/// A filter on the table runs before its arrays are unnested; one on the
/// elements, or one that can fail on a row, after.
#[tokio::test]
async fn filters_on_the_table_go_below_unnest() {
    let c = connect().await;
    for (from, predicate, below) in [
        ("t, UNNEST(tags) AS u(x)", "id = 1", true),
        ("t LEFT JOIN UNNEST(tags) AS u(x) ON TRUE", "id = 1", true),
        // Through the projection that makes a column of each field.
        ("t, UNNEST(items) AS u(x, y)", "id = 1", true),
        ("t, UNNEST(tags) AS u(x)", "x = 'a'", false),
        ("t, UNNEST(tags) AS u(x)", "10 / id = 1", false),
        ("t, UNNEST(tags) AS u(x)", "id > random()", false),
    ] {
        let plan = rows(
            &c,
            &format!("EXPLAIN SELECT id, x FROM {from} WHERE {predicate}"),
        )
        .await
        .join("\n");
        let unnest = plan.find("ProjectSet").expect("a ProjectSet");
        let filter = plan.find("Filter").expect("a Filter");
        assert_eq!(filter > unnest, below, "{from} WHERE {predicate}\n{plan}");
    }
}

#[tokio::test]
async fn unnest_refuses_what_it_cannot_do() {
    let c = connect().await;
    for (sql, expected) in [
        (
            "SELECT * FROM t LEFT JOIN UNNEST(tags) AS u(tag) ON tag = 'a'",
            "LEFT JOIN UNNEST(...) takes ON TRUE only",
        ),
        (
            "SELECT * FROM t RIGHT JOIN UNNEST(tags) AS u(tag) ON TRUE",
            "RIGHT and FULL JOIN UNNEST(...) are not supported",
        ),
        (
            "SELECT * FROM t JOIN UNNEST(tags) AS u(id) USING (id)",
            "USING is not supported",
        ),
        (
            "SELECT * FROM t, UNNEST(attrs) AS u(k, v) RIGHT JOIN t o ON o.id = v",
            "RIGHT and FULL JOIN after an UNNEST",
        ),
        (
            "SELECT * FROM t, UNNEST(id)",
            "function unnest(Int64) does not exist: unnest takes arrays and maps",
        ),
        (
            "SELECT * FROM UNNEST(NULL)",
            "could not determine the type of the argument of unnest()",
        ),
        (
            "SELECT * FROM t, UNNEST(attrs) AS u(k)",
            "Column alias list has 1 entries but 'u' has 2 columns available",
        ),
        (
            "SELECT * FROM t, UNNEST(tags) WITH OFFSET",
            "WITH ORDINALITY",
        ),
        ("SELECT * FROM UNNEST(tags), t", "tags"),
        ("SELECT unnest_outer(tags) FROM t", "unnest_outer"),
    ] {
        let message = error(&c, sql).await;
        assert!(message.contains(expected), "{sql}: {message}");
    }
}
