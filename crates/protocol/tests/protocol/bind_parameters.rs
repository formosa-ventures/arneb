//! Prepared statements over pgwire's extended query protocol. Exercise
//! parameter descriptions, repeated binary binds and recovery after errors.

use std::sync::Arc;

use arrow::array::StringArray;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use tokio::net::TcpListener;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};

/// A server with one table `t(v varchar)` holding the single row `secret`.
async fn start_server() -> u16 {
    let arrow_schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(StringArray::from(vec!["secret"]))],
    )
    .unwrap();
    let table = Arc::new(MemoryTable::new(
        vec![ColumnInfo {
            name: "v".to_string(),
            data_type: DataType::Utf8,
            nullable: false,
        }],
        vec![batch],
    ));
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", table);
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let cm = Arc::new(CatalogManager::new("memory", "default"));
    cm.register_catalog("memory", catalog.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(catalog, "default")),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        cm,
        Arc::new(registry),
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    port
}

async fn connect(port: u16) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=test dbname=memory"),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(conn);
    client
}

#[tokio::test]
async fn declared_parameters_take_precedence_over_casts_and_fill_unknown_slots() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare_typed(
            "SELECT CAST($1 AS BIGINT), CAST($2 AS INTEGER), CAST($3 AS BOOLEAN)",
            &[Type::INT4, Type::UNKNOWN],
        )
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::INT4, Type::INT4, Type::BOOL]);
    assert_eq!(*stmt.columns()[0].type_(), Type::INT8);

    let row = client
        .query_one(&stmt, &[&45i32, &7i32, &true])
        .await
        .unwrap();

    assert_eq!(row.get::<_, i64>(0), 45);
    assert_eq!(row.get::<_, i32>(1), 7);
    assert!(row.get::<_, bool>(2));
}

#[tokio::test]
async fn declared_projection_types_survive_sort_limit_and_distinct() {
    let client = connect(start_server().await).await;

    for sql in [
        "SELECT $1 AS v LIMIT 1",
        "SELECT $1 AS v ORDER BY v",
        "SELECT DISTINCT $1 AS v ORDER BY v LIMIT 1",
        "SELECT $1 AS v, CAST($1 AS BIGINT) AS wide ORDER BY v LIMIT 1",
    ] {
        let stmt = client.prepare_typed(sql, &[Type::INT4]).await.unwrap();

        assert_eq!(stmt.params(), &[Type::INT4]);
        assert_eq!(stmt.columns()[0].type_(), &Type::INT4, "{sql}");

        let row = client.query_one(&stmt, &[&42i32]).await.unwrap();

        assert_eq!(row.get::<_, i32>("v"), 42);

        if stmt.columns().len() == 2 {
            assert_eq!(row.get::<_, i64>("wide"), 42);
        }
    }
}

#[tokio::test]
async fn bare_parameters_keep_the_declared_type_in_binary_results() {
    use rust_decimal::Decimal;

    let client = connect(start_server().await).await;

    let types = [Type::INT4, Type::NUMERIC, Type::INT2];

    let stmt = client
        .prepare_typed(
            "SELECT $1 AS i, $2 AS amount, $3 AS x, CAST($1 AS BIGINT) AS widened, $1 AS again",
            &types,
        )
        .await
        .unwrap();

    assert_eq!(stmt.params(), types);

    let columns: Vec<_> = stmt.columns().iter().map(|c| c.type_().clone()).collect();

    assert_eq!(
        columns,
        [
            Type::INT4,
            Type::NUMERIC,
            Type::INT2,
            Type::INT8,
            Type::INT4
        ]
    );

    let decimal = Decimal::new(-12345, 3);

    let row = client
        .query_one(&stmt, &[&45i32, &decimal, &7i16])
        .await
        .unwrap();

    assert_eq!(row.get::<_, i32>("i"), 45);
    assert_eq!(row.get::<_, Decimal>("amount"), decimal);
    assert_eq!(row.get::<_, i16>("x"), 7);
    assert_eq!(row.get::<_, i64>("widened"), 45);
    assert_eq!(row.get::<_, i32>("again"), 45);
}

#[tokio::test]
async fn binary_numeric_parameters_preserve_fractional_digits_and_nulls() {
    use rust_decimal::Decimal;

    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT CAST($1 AS DECIMAL(38, 8))")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::NUMERIC]);

    for value in [
        Some(Decimal::new(123400, 4)),
        Some(Decimal::new(-1, 8)),
        Some(Decimal::ZERO),
        None,
        Some(Decimal::new(1000000, 0)),
    ] {
        let row = client.query_one(&stmt, &[&value]).await.unwrap();

        assert_eq!(row.get::<_, Option<Decimal>>(0), value);
    }
}

#[tokio::test]
async fn prepared_mixed_types_survive_nulls_and_rebinding() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare(
            "SELECT CAST($3 AS BOOLEAN) AS flag, CAST($1 AS INTEGER) AS n, \
             CAST($4 AS DOUBLE PRECISION) AS d, CAST($2 AS VARCHAR) AS s, \
             CAST($1 AS INTEGER) AS repeated",
        )
        .await
        .unwrap();

    assert_eq!(
        stmt.params(),
        &[Type::INT4, Type::VARCHAR, Type::BOOL, Type::FLOAT8]
    );

    for (n, s, flag, d) in [
        (Some(i32::MIN), Some("  left  "), Some(false), Some(-1.25)),
        (None, None, None, None),
        (Some(i32::MAX), Some(""), Some(true), Some(0.0)),
        (Some(0), None, Some(false), Some(3.125)),
    ] {
        let row = client.query_one(&stmt, &[&n, &s, &flag, &d]).await.unwrap();

        assert_eq!(row.get::<_, Option<bool>>("flag"), flag);

        assert_eq!(row.get::<_, Option<i32>>("n"), n);
        assert_eq!(row.get::<_, Option<f64>>("d"), d);
        assert_eq!(row.get::<_, Option<&str>>("s"), s);
        assert_eq!(row.get::<_, Option<i32>>("repeated"), n);
    }
}

#[tokio::test]
async fn prepared_integer_limits_round_trip_as_binary() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT CAST($1 AS SMALLINT), CAST($2 AS BIGINT)")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::INT2, Type::INT8]);

    for (small, big) in [(i16::MIN, i64::MIN), (0, 0), (i16::MAX, i64::MAX)] {
        let row = client.query_one(&stmt, &[&small, &big]).await.unwrap();

        assert_eq!(row.get::<_, i16>(0), small);
        assert_eq!(row.get::<_, i64>(1), big);
    }
}

#[tokio::test]
async fn prepared_dates_and_timestamps_preserve_subseconds() {
    use chrono::{NaiveDate, NaiveDateTime};

    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT CAST($1 AS DATE), CAST($2 AS TIMESTAMP)")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::DATE, Type::TIMESTAMP]);

    for date in ["1969-12-31", "2000-01-01", "2024-02-29"] {
        let day = date.parse::<NaiveDate>().unwrap();
        let timestamp = day.and_hms_micro_opt(23, 59, 59, 123456).unwrap();

        let row = client.query_one(&stmt, &[&day, &timestamp]).await.unwrap();

        assert_eq!(row.get::<_, NaiveDate>(0), day);

        assert_eq!(row.get::<_, NaiveDateTime>(1), timestamp);
    }
}

#[tokio::test]
async fn prepared_text_preserves_quotes_whitespace_and_placeholder_like_values() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT $1 AS v, '$2' AS \"$3\", $1 AS again /* $4 */ -- $5")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::VARCHAR]);

    for value in [
        "",
        "   ",
        " a  ",
        "a'b\"c",
        "$1 $$ $2",
        "/* ? */ -- $3",
        "茶\nβ",
    ] {
        let row = client.query_one(&stmt, &[&value]).await.unwrap();

        assert_eq!(row.get::<_, &str>("v"), value);

        assert_eq!(row.get::<_, &str>("$3"), "$2");
        assert_eq!(row.get::<_, &str>("again"), value);
    }
}

#[tokio::test]
async fn prepared_double_digit_positions_do_not_overlap() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT $10, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::VARCHAR; 10]);

    let row = client
        .query_one(
            &stmt,
            &[&"a", &"b", &"c", &"d", &"e", &"f", &"g", &"h", &"i", &"$1"],
        )
        .await
        .unwrap();

    let values: Vec<&str> = (0..row.len()).map(|i| row.get(i)).collect();

    assert_eq!(
        values,
        ["$1", "a", "b", "c", "d", "e", "f", "g", "h", "i", "$1"]
    );
}

#[tokio::test]
async fn prepared_execution_recovers_after_division_by_zero() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT 12 / CAST($1 AS BIGINT) AS n")
        .await
        .unwrap();

    let err = client.query_one(&stmt, &[&0i64]).await.unwrap_err();

    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::DIVISION_BY_ZERO)
    );

    let row = client.query_one(&stmt, &[&3i64]).await.unwrap();

    assert_eq!(row.get::<_, i64>("n"), 4);
}

#[tokio::test]
async fn prepared_queries_keep_independent_bindings_and_result_shapes() {
    let client = connect(start_server().await).await;

    let by_name = client
        .prepare("SELECT v FROM t WHERE v = $1")
        .await
        .unwrap();
    let constant = client.prepare("SELECT 1 AS n").await.unwrap();

    assert!(constant.params().is_empty());

    for name in [Some("secret"), Some("absent"), None, Some("secret")] {
        let rows = client.query(&by_name, &[&name]).await.unwrap();

        assert_eq!(rows.len(), usize::from(name == Some("secret")));

        let row = client.query_one(&constant, &[]).await.unwrap();

        assert_eq!(row.get::<_, i64>("n"), 1);
    }
}

#[tokio::test]
async fn a_declared_integer_can_be_both_projected_and_a_literal_argument() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare_typed(
            "SELECT $1 AS n, CAST(round(1.2345, $1) AS DOUBLE) AS r",
            &[Type::INT2],
        )
        .await
        .unwrap();

    let row = client.query_one(&stmt, &[&2i16]).await.unwrap();

    assert_eq!(row.get::<_, i16>("n"), 2);
    assert_eq!(row.get::<_, f64>("r"), 1.23);
}

#[tokio::test]
async fn a_repeated_parameter_accepts_mixed_integer_widths() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT v FROM t WHERE CAST(1 AS INTEGER) = $1 OR CAST(2 AS BIGINT) = $1")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::INT8]);

    for value in [1i64, 2] {
        let row = client.query_one(&stmt, &[&value]).await.unwrap();

        assert_eq!(row.get::<_, &str>(0), "secret");
    }
}

#[tokio::test]
async fn conflicting_parameter_types_report_a_type_error() {
    let client = connect(start_server().await).await;

    let err = client
        .prepare("SELECT v FROM t WHERE v = $1 AND $1 = DATE '2020-01-01'")
        .await
        .unwrap_err();

    assert_eq!(err.code().unwrap().code(), "42P08");
}

#[tokio::test]
async fn describe_counts_only_parameters_that_fit_the_wire_format() {
    let client = connect(start_server().await).await;

    let literal = client.prepare("SELECT '$65536' AS v -- $2").await.unwrap();

    assert!(literal.params().is_empty());

    let err = client.prepare("SELECT $65536").await.unwrap_err();

    assert_eq!(err.code().unwrap().code(), "54000");
}

#[tokio::test]
async fn repeated_parameter_uses_the_first_direct_cast_hint() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT CAST($1 AS SMALLINT) AS n, CAST($1 AS VARCHAR) AS s")
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[tokio_postgres::types::Type::INT2]);

    let row = client.query_one(&stmt, &[&7i16]).await.unwrap();

    assert_eq!(row.get::<_, i16>(0), 7);
    assert_eq!(row.get::<_, String>(1), "7");

    let row = client.query_one(&stmt, &[&None::<i16>]).await.unwrap();

    assert_eq!(row.get::<_, Option<i16>>(0), None);
    assert_eq!(row.get::<_, Option<String>>(1), None);
}

#[tokio::test]
async fn ordered_limit_can_be_rebound_after_a_negative_value() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT v FROM t ORDER BY v LIMIT $1")
        .await
        .unwrap();

    let err = client.query(&stmt, &[&-1i64]).await.unwrap_err();

    assert!(
        err.as_db_error()
            .unwrap()
            .message()
            .contains("must be non-negative"),
        "{err:?}"
    );

    assert!(client.query(&stmt, &[&0i64]).await.unwrap().is_empty());

    let row = client.query_one(&stmt, &[&1i64]).await.unwrap();

    assert_eq!(row.get::<_, &str>(0), "secret");
}

#[tokio::test]
async fn zero_limit_preserves_parent_results() {
    let client = connect(start_server().await).await;

    let count = client
        .query_one("SELECT COUNT(*) FROM (SELECT v FROM t LIMIT 0) sub", &[])
        .await
        .unwrap();

    assert_eq!(count.get::<_, i64>(0), 0);

    let scalar = client
        .query_one("SELECT (SELECT v FROM t ORDER BY v LIMIT 0)", &[])
        .await
        .unwrap();

    assert!(scalar.get::<_, Option<String>>(0).is_none());
}

#[tokio::test]
async fn zero_limit_input_preserves_global_aggregate_values() {
    let client = connect(start_server().await).await;

    let row = client
        .query_one(
            "SELECT COUNT(DISTINCT x), SUM(x), AVG(x), MIN(x), MAX(x), COALESCE(SUM(x), 0)
             FROM (SELECT CAST(7 AS BIGINT) AS x FROM t LIMIT $1) sub",
            &[&0i64],
        )
        .await
        .unwrap();

    assert_eq!(row.get::<_, i64>(0), 0);
    assert_eq!(row.get::<_, Option<i64>>(1), None);
    assert_eq!(row.get::<_, Option<f64>>(2), None);
    assert_eq!(row.get::<_, Option<i64>>(3), None);
    assert_eq!(row.get::<_, Option<i64>>(4), None);
    assert_eq!(row.get::<_, i64>(5), 0);
}

#[tokio::test]
async fn zero_limit_returns_no_rows_for_grouped_filtered_or_limited_aggregates() {
    let client = connect(start_server().await).await;

    for sql in [
        "SELECT v, COUNT(*) FROM (SELECT v FROM t LIMIT $1) sub GROUP BY v",
        "SELECT COUNT(*) FROM (SELECT v FROM t LIMIT $1) sub HAVING COUNT(*) > 0",
        "SELECT COUNT(*) FROM t LIMIT $1",
    ] {
        let rows = client.query(sql, &[&0i64]).await.unwrap();

        assert!(rows.is_empty(), "{sql}");
    }
}

#[tokio::test]
async fn unordered_limit_can_be_rebound_after_zero() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT v AS label FROM t LIMIT $1")
        .await
        .unwrap();

    assert_eq!(stmt.columns()[0].name(), "label");
    assert!(client.query(&stmt, &[&0i64]).await.unwrap().is_empty());

    let row = client.query_one(&stmt, &[&1i64]).await.unwrap();

    assert_eq!(row.get::<_, &str>(0), "secret");
}

/// Binding `$2 = '$1'` must not pull `$1`'s value into the statement a
/// second time. If it did, `$1`'s text would land outside its quotes and
/// run as SQL: here `OR 1=1` would return the row.
#[tokio::test]
async fn a_parameter_that_looks_like_a_placeholder_cannot_inject_sql() {
    let port = start_server().await;
    let c = connect(port).await;
    let rows = c
        .query(
            "SELECT v FROM t WHERE v = $1 AND v = $2",
            &[&" OR 1=1 --", &"$1"],
        )
        .await
        .unwrap();
    assert!(rows.is_empty(), "no row matches both literal values");

    // The values bind exactly as sent.
    let rows = c
        .query("SELECT $1 AS a, $2 AS b", &[&"it's $2", &"$1"])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), "it's $2");
    assert_eq!(rows[0].get::<_, String>(1), "$1");
}

/// A negative number bound after a minus sign must stay one value. Inlined
/// as is, `5-$1` with `$1 = -1` became `5--1`, and the `--` turned the rest
/// of the statement (here the WHERE clause) into a comment.
#[tokio::test]
async fn a_negative_parameter_after_a_minus_cannot_comment_out_the_rest() {
    let port = start_server().await;
    let c = connect(port).await;
    let stmt = c
        .prepare_typed(
            "SELECT v, 5-$1 AS n FROM t WHERE v = $2",
            &[
                tokio_postgres::types::Type::INT8,
                tokio_postgres::types::Type::TEXT,
            ],
        )
        .await
        .unwrap();
    let rows = c.query(&stmt, &[&-1i64, &"nope"]).await.unwrap();
    assert!(rows.is_empty(), "the WHERE clause must still apply");
    let rows = c.query(&stmt, &[&-1i64, &"secret"]).await.unwrap();
    assert_eq!(rows.len(), 1);
}

/// The length in `$1::varchar(3)` cuts the value. The types that the client is
/// told, of the parameters and of the columns, are those without a length.
#[tokio::test]
async fn a_varchar_length_cuts_a_parameter_and_leaves_its_type() {
    let client = connect(start_server().await).await;
    let mut types = Vec::new();
    for (scalar, array, expected) in [
        ("varchar", "varchar[]", ("abcdef", vec!["xyz", "x"])),
        ("varchar(3)", "varchar(2)[]", ("abc", vec!["xy", "x"])),
    ] {
        let sql = format!("SELECT $1::{scalar} AS a, $2::{array} AS b FROM t");
        let stmt = client.prepare(&sql).await.unwrap();
        let columns: Vec<_> = stmt.columns().iter().map(|c| c.type_().clone()).collect();
        types.push((stmt.params().to_vec(), columns));
        let row = client
            .query_one(&stmt, &[&"abcdef", &vec!["xyz", "x"]])
            .await
            .unwrap();
        let got: (&str, Vec<&str>) = (row.get(0), row.get(1));
        assert_eq!(got, expected, "{sql}");
    }
    assert_eq!(types[0], types[1]);

    let row = client
        .query_one("SELECT CHAR 'ab' FROM t", &[])
        .await
        .unwrap();
    assert_eq!(
        row.columns()[0].type_(),
        &tokio_postgres::types::Type::BPCHAR
    );
    assert_eq!(row.get::<_, &str>(0), "ab");
}

/// A text parameter is the value itself, not a SQL literal: a doubled quote,
/// quotes around it and backslashes are part of it.
#[tokio::test]
async fn a_text_parameter_keeps_its_quotes() {
    let client = connect(start_server().await).await;
    let values = [
        "it's", "it''s", "''", "'", "'''", "'a'", "''a''", r"a\\b", r"a\'b", r"\", " ' ", "",
    ];
    for sql in ["SELECT $1", "SELECT $1::text", "SELECT CAST($1 AS VARCHAR)"] {
        let echo = client.prepare_typed(sql, &[Type::TEXT]).await.unwrap();
        for value in values {
            let text = client
                .query_one(&echo, &[&crate::support::TextParam(value)])
                .await
                .unwrap();
            assert_eq!(text.get::<_, &str>(0), value, "text: {sql}");
            let binary = client.query_one(&echo, &[&value]).await.unwrap();
            assert_eq!(binary.get::<_, &str>(0), value, "binary: {sql}");
        }
    }

    let same = client.prepare("SELECT $1 = 'it''''s'").await.unwrap();
    let row = client
        .query_one(&same, &[&crate::support::TextParam("it''s")])
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));
}

/// The same inside an array.
#[tokio::test]
async fn a_text_array_parameter_keeps_its_quotes() {
    let client = connect(start_server().await).await;
    let echo = client
        .prepare_typed("SELECT $1::text[]", &[Type::TEXT_ARRAY])
        .await
        .unwrap();
    let row = client
        .query_one(
            &echo,
            &[&crate::support::TextParam(r#"{it''s,"'a'","''",'}"#)],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Vec<String>>(0), ["it''s", "'a'", "''", "'"]);
}

/// Quotes do not turn a malformed value of another type into a good one.
#[tokio::test]
async fn quotes_around_a_number_or_date_are_refused() {
    let client = connect(start_server().await).await;
    for (ty, text) in [
        (Type::INT8, "'1'"),
        (Type::FLOAT8, "'1.5'"),
        (Type::NUMERIC, "'1.5'"),
        (Type::BOOL, "'true'"),
        (Type::DATE, "'2024-01-01'"),
        (Type::TIMESTAMP, "'2024-01-01 00:00:00'"),
    ] {
        let echo = client
            .prepare_typed("SELECT $1", std::slice::from_ref(&ty))
            .await
            .unwrap();
        let error = client
            .query_one(&echo, &[&crate::support::TextParam(text)])
            .await
            .expect_err(text);
        let code = error.code().unwrap().code().to_owned();
        assert!(["22P02", "22007"].contains(&code.as_str()), "{ty}: {code}");
    }
}

/// Text that is not UTF-8 or that holds a NUL byte is an error of its
/// statement in both formats, alone and in an array.
#[tokio::test]
async fn text_parameters_that_are_not_text_are_refused() {
    use tokio_postgres::types::{Format, IsNull, ToSql};

    #[derive(Debug)]
    struct Raw(Vec<u8>, Format);
    impl ToSql for Raw {
        fn to_sql(
            &self,
            _: &Type,
            out: &mut bytes::BytesMut,
        ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
            out.extend_from_slice(&self.0);
            Ok(IsNull::No)
        }
        fn accepts(_: &Type) -> bool {
            true
        }
        fn encode_format(&self, _: &Type) -> Format {
            self.1
        }
        tokio_postgres::types::to_sql_checked!();
    }

    let client = connect(start_server().await).await;
    for bytes in [&b"caf\xe9"[..], b"a\0b", b"\0"] {
        let text_array = [b"{", bytes, b"}"].concat();
        let mut binary_array = Vec::new();
        for word in [1, 0, Type::TEXT.oid(), 1, 1, bytes.len() as u32] {
            binary_array.extend_from_slice(&word.to_be_bytes());
        }
        binary_array.extend_from_slice(bytes);
        for (ty, value) in [
            (Type::TEXT, Raw(bytes.to_vec(), Format::Text)),
            (Type::INT8, Raw(bytes.to_vec(), Format::Text)),
            (Type::DATE, Raw(bytes.to_vec(), Format::Text)),
            (Type::TEXT, Raw(bytes.to_vec(), Format::Binary)),
            (Type::VARCHAR, Raw(bytes.to_vec(), Format::Binary)),
            (Type::TEXT_ARRAY, Raw(text_array, Format::Text)),
            (Type::TEXT_ARRAY, Raw(binary_array, Format::Binary)),
        ] {
            let echo = client
                .prepare_typed("SELECT $1", std::slice::from_ref(&ty))
                .await
                .unwrap();
            let error = client.query_one(&echo, &[&value]).await.unwrap_err();
            let code = error.code().map(|c| c.code());
            assert_eq!(code, Some("22021"), "{ty} {value:?}: {error}");
        }
    }
    let row = client.query_one("SELECT 1", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
}

/// Bytes keep every value in both formats, and the type is inferred from a
/// `VARBINARY` operand, as for other types.
#[tokio::test]
async fn bytes_bind_in_binary_and_text() {
    let client = connect(start_server().await).await;
    let all: Vec<u8> = (0..=255).collect();

    for sql in ["SELECT $1::bytea", "SELECT CAST($1 AS VARBINARY)"] {
        let echo = client.prepare(sql).await.unwrap();
        assert_eq!(echo.params(), &[Type::BYTEA], "{sql}");
        assert_eq!(echo.columns()[0].type_(), &Type::BYTEA, "{sql}");
        for value in [Some(all.clone()), Some(vec![]), None] {
            let row = client.query_one(&echo, &[&value]).await.unwrap();
            assert_eq!(row.get::<_, Option<Vec<u8>>>(0), value, "{sql}");
        }
    }

    let declared = client
        .prepare_typed("SELECT $1", &[Type::BYTEA])
        .await
        .unwrap();
    assert_eq!(declared.columns()[0].type_(), &Type::BYTEA);
    for value in [Some(all), None] {
        let row = client.query_one(&declared, &[&value]).await.unwrap();
        assert_eq!(row.get::<_, Option<Vec<u8>>>(0), value);
    }

    let compared = client.prepare("SELECT X'6162' = $1").await.unwrap();
    assert_eq!(compared.params(), &[Type::BYTEA]);
    let row = client.query_one(&compared, &[&&b"ab"[..]]).await.unwrap();
    assert!(row.get::<_, bool>(0));
    for (text, equal) in [
        (r"\x6162", true),
        (r"\141b", true),
        ("ab", true),
        ("b", false),
    ] {
        let row = client
            .query_one(&compared, &[&crate::support::TextParam(text)])
            .await;
        assert_eq!(row.unwrap().get::<_, bool>(0), equal, "{text}");
    }
    for text in [r"\x616", r"\xzz", r"a\b"] {
        let error = client
            .query_one(&compared, &[&crate::support::TextParam(text)])
            .await
            .unwrap_err();
        assert_eq!(error.code().unwrap().code(), "22P02", "{text}");
    }
}

/// The same for arrays of bytes, with the type declared, cast to or inferred.
#[tokio::test]
async fn arrays_of_bytes_bind_in_binary_and_text() {
    let client = connect(start_server().await).await;
    let all: Vec<u8> = (0..=255).collect();
    let arrays = [
        Some(vec![Some(all), None, Some(vec![]), Some(b"NULL".to_vec())]),
        Some(vec![]),
        None,
    ];

    for sql in ["SELECT $1::bytea[]", "SELECT CAST($1 AS VARBINARY[])"] {
        let echo = client.prepare(sql).await.unwrap();
        assert_eq!(echo.params(), &[Type::BYTEA_ARRAY], "{sql}");
        assert_eq!(echo.columns()[0].type_(), &Type::BYTEA_ARRAY, "{sql}");
        for value in &arrays {
            let row = client.query_one(&echo, &[value]).await.unwrap();
            assert_eq!(&row.get::<_, Option<Vec<Option<Vec<u8>>>>>(0), value);
        }
        let text = crate::support::TextParam(r#"{"\\x6162",NULL,ab,"\\141b"}"#);
        let row = client.query_one(&echo, &[&text]).await.unwrap();
        let ab = || Some(b"ab".to_vec());
        assert_eq!(
            row.get::<_, Vec<Option<Vec<u8>>>>(0),
            [ab(), None, ab(), ab()],
            "{sql}"
        );
    }

    let any = client.prepare("SELECT X'6162' = ANY ($1)").await.unwrap();
    assert_eq!(any.params(), &[Type::BYTEA_ARRAY]);
    for (value, found) in [(vec![&b"a"[..], b"ab"], true), (vec![b"a"], false)] {
        let row = client.query_one(&any, &[&value]).await.unwrap();
        assert_eq!(row.get::<_, bool>(0), found);
    }
    for (text, found) in [(r#"{"\\x6162"}"#, true), (r#"{"\\x61"}"#, false)] {
        let row = client
            .query_one(&any, &[&crate::support::TextParam(text)])
            .await;
        assert_eq!(row.unwrap().get::<_, bool>(0), found, "{text}");
    }
    for text in [r#"{"\\x616"}"#, r"\x6162"] {
        let error = client
            .query_one(&any, &[&crate::support::TextParam(text)])
            .await
            .unwrap_err();
        assert_eq!(error.code().unwrap().code(), "22P02", "{text}");
    }
}
