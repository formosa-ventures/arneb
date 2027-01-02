//! Scalar functions through the whole engine: what the planner makes of
//! their arguments, and their results. Expected values are Trino 484's.

use arneb::{Connection, Value};

/// The one row of `sql`, its columns joined with `|`.
async fn row(conn: &Connection, sql: &str) -> Result<String, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let batch = result
        .batches()
        .iter()
        .find(|b| b.num_rows() > 0)
        .expect("a row");
    let cells = batch.columns().iter().map(|c| match c.is_null(0) {
        true => "NULL".to_string(),
        false => arrow::util::display::array_value_to_string(c, 0).unwrap(),
    });
    Ok(cells.collect::<Vec<_>>().join("|"))
}

#[tokio::test]
async fn results_are_those_of_trino() {
    let conn = Connection::open_in_memory().unwrap();
    for (sql, expected) in [
        (
            "to_hex(md5(X'61')), to_hex(xxhash64(X'')), crc32(X'61')",
            "0CC175B9C0F1B6A831C399E269772661|EF46DB3751D8E999|3904355907",
        ),
        (
            "to_hex(sha1(X'61')), to_hex(hmac_md5(X'61', X'62'))",
            "86F7E437FAA5A7FCE15D1DDCB9EAEAEA377667B8|5E69FAE25F4B4F3E8CC5DE09A8163520",
        ),
        (
            "to_hex(sha256(X'61'))",
            "CA978112CA1BBDCAFAC231B39A23DC4DA786EFF8147C4E72B9807785AFEE48BB",
        ),
        ("md5(NULL), hmac_md5(NULL, X'')", "NULL|NULL"),
        (
            "bitwise_and(19, 25), bitwise_or(19, 25), bitwise_xor(19, 25), bitwise_not(19)",
            "17|27|10|-20",
        ),
        // A shift keeps the type, and with it the number of bits.
        (
            "bitwise_left_shift(TINYINT '7', 6), bitwise_left_shift(7, 6), \
             bitwise_left_shift(1, 64), typeof(bitwise_left_shift(TINYINT '7', 6))",
            "-64|448|0|tinyint",
        ),
        (
            "bitwise_right_shift(TINYINT '-8', 2), bitwise_right_shift(BIGINT '-8', 64), \
             bitwise_right_shift_arithmetic(-8, 2), bitwise_right_shift_arithmetic(-8, 64)",
            "62|0|-2|-1",
        ),
        ("bit_count(-7, 64), bit_count(-7, 8)", "62|6"),
        (
            "to_base(-255, 16), to_base(0, 36), from_base('-FF', 16), from_base('zz', 36)",
            "-ff|0|-255|1295",
        ),
        (
            "width_bucket(5.35, 0.024, 10.06, 5), width_bucket(8, 10, 0, 5), \
             width_bucket(-1, 0, 10, 5), width_bucket(10, 0, 10, 5)",
            "3|1|0|6",
        ),
        (
            "split('a,b,c', ','), split('a,b,c', ',', 2), split('', ','), split(NULL, ',')",
            "[a, b, c]|[a, b,c]|[]|NULL",
        ),
        ("cardinality(split('a,,', ','))", "3"),
        (
            "url_extract_host('http://h.x:81/p?k=a%20b'), url_extract_port('http://h.x:81/p'), \
             url_extract_parameter('http://h.x:81/p?k=a%20b', 'k'), url_extract_host('no url')",
            "h.x|81|a b|NULL",
        ),
        (
            "url_encode('a b/é'), url_decode('a+b%2F')",
            "a+b%2F%C3%A9|a b/",
        ),
        (
            "to_iso8601(DATE '2020-01-02'), \
             to_iso8601(CAST(TIMESTAMP '1969-12-31 23:59:59.5' AS TIMESTAMP(6))), \
             from_iso8601_date('2020-W10-3'), from_iso8601_date('2020-123')",
            "2020-01-02|1969-12-31T23:59:59.500000|2020-03-04|2020-05-02",
        ),
    ] {
        let sql = format!("SELECT {sql}");
        assert_eq!(row(&conn, &sql).await.as_deref(), Ok(expected), "{sql}");
    }
}

#[tokio::test]
async fn arguments_outside_the_domain_are_errors() {
    let conn = Connection::open_in_memory().unwrap();
    for (sql, message) in [
        (
            "md5('a')",
            "md5 takes a varbinary, not varchar: use to_utf8",
        ),
        ("hmac_md5(X'61')", "hmac_md5 takes 2 argument(s), got 1"),
        ("hmac_md5(X'61', X'')", "the key must not be empty"),
        (
            "bitwise_and(1.5, 2)",
            "bitwise_and takes an integer, not decimal(2,1)",
        ),
        ("split(5, ',')", "split takes a varchar, not bigint"),
        ("split('a')", "split takes 2 or 3 argument(s), got 1"),
        ("split('a', '')", "the delimiter must not be empty"),
        ("split('a', ',', 0)", "the limit must be positive"),
        ("bit_count(2, 2)", "2 does not fit into 2 bits"),
        ("to_base(1, 37)", "the radix must be from 2 to 36"),
        ("from_base('12', 2)", "not a base-2 BIGINT: 12"),
        ("width_bucket(1, 2, 2, 3)", "the bounds must differ"),
        (
            "url_decode('%4')",
            "% must be followed by two hexadecimal digits",
        ),
        (
            "to_iso8601('2020-01-01')",
            "to_iso8601 takes a date or timestamp, not varchar",
        ),
        (
            "from_iso8601_date('20200511')",
            "not an ISO 8601 date: 20200511",
        ),
    ] {
        let error = row(&conn, &format!("SELECT {sql}")).await.unwrap_err();
        assert!(error.contains(message), "{sql}: {error}");
    }
}

/// A parameter is of the type the function takes.
#[tokio::test]
async fn parameters_get_the_type_of_the_argument() {
    let conn = Connection::open_in_memory().unwrap();
    let statement = conn.prepare("SELECT to_hex(md5($1)), bitwise_and($2, 6), split($3, ',')");
    let result = statement
        .query(&[
            Value::from(b"a".to_vec()),
            Value::from(3i64),
            Value::from("a,b"),
        ])
        .await
        .unwrap();
    let batch = &result.batches()[0];
    let cells: Vec<_> = batch
        .columns()
        .iter()
        .map(|c| arrow::util::display::array_value_to_string(c, 0).unwrap())
        .collect();
    assert_eq!(cells, ["0CC175B9C0F1B6A831C399E269772661", "2", "[a, b]"]);
}
