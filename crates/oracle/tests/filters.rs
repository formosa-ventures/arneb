//! Filters against a real Oracle loaded with `docker/oracle/init`.
//! Skipped unless `ARNEB_TEST_ORACLE_URL` is set.
//!
//! Every query runs twice: on the Oracle table, and on a copy of it in
//! memory, where no filter is pushed. A filter Oracle applies in its own
//! way makes the results differ.

mod common;

use std::sync::{Arc, Mutex, OnceLock};

use arneb_catalog::CatalogManager;
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Decimal128Type;
use common::{connect, read, table};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

/// The statements sent, from the connector's debug events.
fn statements() -> &'static Mutex<Vec<String>> {
    static STATEMENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    struct Capture;
    struct Sql(Option<String>);
    impl Visit for Sql {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "sql" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }
    impl<S: tracing::Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "arneb::rdbms" {
                let mut sql = Sql(None);
                event.record(&mut sql);
                statements().lock().unwrap().extend(sql.0);
            }
        }
    }
    STATEMENTS.get_or_init(|| {
        let subscriber = tracing_subscriber::registry().with(Capture);
        let _ = tracing::subscriber::set_global_default(subscriber);
        Mutex::default()
    })
}

/// A table, its columns with the operators that must be pushed, and literals.
type Case = (
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static [&'static str],
);

struct Engines {
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
}

impl Engines {
    async fn ids(&self, table: &str, condition: &str) -> Result<Vec<i128>, String> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let sql = format!("SELECT id FROM {table} t WHERE {condition}");
        let (_, batches) =
            arneb_engine::execute_query(&sql, &self.catalogs, &self.connectors, None, &pool)
                .await
                .map_err(|e| e.to_string())?;
        let values = |b: &RecordBatch| {
            b.column(0)
                .as_primitive::<Decimal128Type>()
                .values()
                .to_vec()
        };
        let mut ids: Vec<i128> = batches.iter().flat_map(values).collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// Runs the condition on both tables; whether Oracle got a filter.
    async fn check(&self, table: &str, condition: &str) -> bool {
        let local = self
            .ids(&format!("memory.default.{table}"), condition)
            .await;
        let local = local.unwrap_or_else(|e| panic!("{condition}: {e}"));
        statements().lock().unwrap().clear();
        let remote = self
            .ids(&format!("ora.arneb_test.{table}"), condition)
            .await;
        let sent = statements().lock().unwrap().join("; ");
        assert_eq!(remote, Ok(local), "{condition}\n{sent}");
        eprintln!("{condition}\n    {sent}");
        sent.contains(" WHERE ")
    }
}

/// One test, because the captured statements are shared.
#[tokio::test]
async fn filters_keep_the_rows_arneb_would() {
    let cat = connect(require_oracle!()).await;
    statements();
    let schema = Arc::new(MemorySchema::new());
    for name in ["times", "numbers", "strings"] {
        let columns = table(&cat, "arneb_test", name).await.schema();
        let batch = read(&cat, name, (0..columns.len()).collect()).await;
        schema.register_table(name, Arc::new(MemoryTable::new(columns, vec![batch])));
    }
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", schema);
    let catalogs = CatalogManager::new("memory", "default");
    let connectors = ConnectorRegistry::new();
    connectors.register("ora", Arc::new(cat.connector_factory()));
    catalogs.register_catalog("ora", Arc::new(cat));
    connectors.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory.clone(), "default")),
    );
    catalogs.register_catalog("memory", memory);
    let e = Engines {
        catalogs,
        connectors,
    };

    // Columns, literals, and the operators that are pushed with them (the
    // rest may go either way).
    const ALL: &str = "= <> < <= > >=";
    let cases: &[Case] = &[
        (
            "times",
            &[("d", ALL), ("ts6", ALL), ("ts0", ALL), ("ts9", "< >=")],
            &[
                "TIMESTAMP '2024-01-01 00:00:00'",
                "TIMESTAMP '2024-01-01 00:00:00.000001'",
                "TIMESTAMP '2023-12-31 23:59:59.999999'",
                "TIMESTAMP '9999-12-31 23:59:59'",
                "TIMESTAMP '9999-12-31 23:59:59.999999'",
                "DATE '2024-01-01'",
            ],
        ),
        (
            "times",
            &[("d", ""), ("ts6", ""), ("ts0", ""), ("ts9", "")],
            &[
                "TIMESTAMP '1582-10-15 00:00:00'",
                "TIMESTAMP '1582-10-04 00:00:00'",
                "TIMESTAMP '0001-01-01 00:00:00'",
            ],
        ),
        (
            "times",
            &[("tz6", ALL), ("ltz", ALL), ("tz9", "< >=")],
            &[
                "TIMESTAMP '2024-01-01 00:00:00 UTC'",
                "TIMESTAMP '2024-01-01 08:00:00.000001 +08:00'",
                "TIMESTAMP '2023-12-31 23:59:59.999999 UTC'",
                "TIMESTAMP '9999-12-31 23:59:59.999999 UTC'",
            ],
        ),
        (
            "numbers",
            &[
                ("big", ALL),
                ("dec2", ALL),
                ("dec38", ALL),
                ("num", ALL),
                ("f", ""),
                ("bd", ""),
            ],
            &[
                "1",
                "0",
                "-1",
                "9223372036854775807",
                "9007199254740993",
                "-300000",
            ],
        ),
        (
            "numbers",
            &[("dec2", ALL), ("num", ALL), ("f", ""), ("bd", "")],
            &["1.5", "0.0001", "-9999999999999.99", "0.1"],
        ),
        ("numbers", &[("big", "")], &["1.5", "-0.5"]),
        ("numbers", &[("frac", "")], &["0", "0.5", "-0.25"]),
        ("numbers", &[("flag", "= <>")], &["true", "false"]),
        (
            "strings",
            &[("v", "= <>"), ("w", "= <>")],
            &[
                "'abc'",
                "'ABC'",
                "'abc '",
                "' '",
                "'z'",
                "'\u{ff21}'",
                "'\u{1f600}'",
                "'o''x'",
            ],
        ),
        // An empty string is NULL to Oracle, and not equal to anything.
        ("strings", &[("v", ""), ("w", "")], &["''"]),
        (
            "strings",
            &[("n", ""), ("c", "")],
            &[
                "'abc'",
                "'abc '",
                "''",
                "' '",
                "'z'",
                "'\u{ff21}'",
                "'\u{1f600}'",
            ],
        ),
    ];
    for (table, columns, literals) in cases {
        for (column, pushed) in *columns {
            for literal in *literals {
                for op in ALL.split(' ') {
                    let boolean = matches!(*literal, "true" | "false");
                    if boolean && !matches!(op, "=" | "<>") {
                        continue;
                    }
                    let sent = e.check(table, &format!("{column} {op} {literal}")).await;
                    if pushed.split(' ').any(|p| p == op) {
                        assert!(sent, "{column} {op} {literal} was not pushed");
                    }
                    e.check(table, &format!("{literal} {op} {column}")).await;
                }
                if !matches!(*literal, "true" | "false") {
                    let list = format!("({literal}, {})", literals[0]);
                    e.check(table, &format!("{column} IN {list}")).await;
                    e.check(table, &format!("{column} NOT IN {list}")).await;
                    e.check(
                        table,
                        &format!("{column} BETWEEN {} AND {literal}", literals[0]),
                    )
                    .await;
                }
            }
            assert!(e.check(table, &format!("{column} IS NULL")).await);
            assert!(e.check(table, &format!("{column} IS NOT NULL")).await);
        }
    }

    // Two columns of one table.
    for (table, pairs) in [
        (
            "times",
            &[
                "d = ts6",
                "ts6 > ts0",
                "ts9 <= ts6",
                "tz6 = ltz",
                "tz9 = tz6",
                "d < ts9",
            ][..],
        ),
        (
            "numbers",
            &[
                "big = dec2",
                "dec2 >= num",
                "num = big",
                "frac = frac",
                "big <= dec38",
                "f = bd",
                "flag = flag",
                "big = f",
            ],
        ),
        (
            "strings",
            &["v = w", "v <> w", "v < w", "v = c", "c = c", "n = v"],
        ),
    ] {
        for condition in pairs {
            e.check(table, condition).await;
        }
    }
    // More values than one IN list may have.
    let many: Vec<String> = (0..2500).map(|i| i.to_string()).collect();
    let many = many.join(", ");
    assert!(e.check("numbers", &format!("big IN ({many})")).await);
    assert!(e.check("numbers", &format!("big NOT IN ({many})")).await);
    for condition in [
        "v LIKE 'a%c'",
        "v LIKE 'abc%'",
        "w LIKE '%c'",
        "w LIKE 'a_c'",
        "w NOT LIKE 'a%'",
        "v LIKE ''",
        "v LIKE '%'",
        "c LIKE 'abc'",
        "c LIKE 'a\\c'",
        "n LIKE 'a%'",
        "v = 'abc' OR v = ''",
        "NOT (v = '')",
        "NOT (v = 'abc' AND w = '')",
        "v IN ('', 'abc') OR id = 5",
        "v IS NULL OR v <> ''",
    ] {
        e.check("strings", condition).await;
    }
}
