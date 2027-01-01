//! Functions over arrays and maps. The expected values are Trino 484's.

use super::nested_types::{check, connect, error, rows};

/// `(expression, value)`, NULL as `~`.
const VALUES: &[(&str, &str)] = &[
    ("cardinality(ARRAY[1, NULL])", "2"),
    ("cardinality(CAST(NULL AS integer[]))", "~"),
    ("element_at(ARRAY[1, 2], -1)", "2"),
    ("element_at(ARRAY[1, 2], 5)", "~"),
    ("element_at(ARRAY[1, 2], -3)", "~"),
    ("element_at(ARRAY[1, 2], 3000000000)", "~"),
    ("element_at(ARRAY[1, 2], NULL)", "~"),
    ("contains(ARRAY[1, NULL], 2)", "~"),
    ("contains(ARRAY[1, NULL], 1)", "t"),
    ("contains(ARRAY[1], NULL)", "~"),
    ("contains(CAST('{}' AS integer[]), NULL)", "~"),
    ("contains(CAST('{}' AS integer[]), 1)", "f"),
    ("contains(ARRAY[1, 2], 2.0)", "t"),
    ("contains(ARRAY[1, 2], 1.5)", "f"),
    ("contains(ARRAY[ARRAY[1], ARRAY[2]], ARRAY[2])", "t"),
    ("array_position(ARRAY[1, NULL, 2], 2)", "3"),
    ("array_position(ARRAY[1], 3)", "0"),
    ("array_position(ARRAY[1, NULL], NULL)", "~"),
    (
        "array_distinct(ARRAY[3, 1, NULL, 3, NULL, 2])",
        "{3,1,NULL,2}",
    ),
    ("array_distinct(ARRAY[nan(), nan(), 0e0, -0e0])", "{NaN,0}"),
    (
        "array_distinct(ARRAY[ARRAY[1, NULL], ARRAY[1, NULL]])",
        "[[1,null]]",
    ),
    ("array_sort(ARRAY[3, NULL, 1, 2])", "{1,2,3,NULL}"),
    (
        "array_sort(ARRAY[nan(), 1e0, -1e0, NULL])",
        "{-1,1,NaN,NULL}",
    ),
    (
        "array_sort(ARRAY[ARRAY[2], ARRAY[1, 3], ARRAY[1]])",
        "[[1],[1,3],[2]]",
    ),
    ("array_max(ARRAY[1, 3, 2])", "3"),
    ("array_max(ARRAY[1, NULL])", "~"),
    ("array_max(CAST('{}' AS integer[]))", "~"),
    ("array_max(ARRAY[nan(), 2e0, 1e0])", "2"),
    ("array_max(ARRAY[nan(), nan()])", "NaN"),
    ("array_min(ARRAY[1e0, nan()])", "1"),
    ("array_min(ARRAY['b', 'a'])", "a"),
    ("array_min(ARRAY[true, false])", "f"),
    ("slice(ARRAY[1, 2, 3, 4], 2, 2)", "{2,3}"),
    ("slice(ARRAY[1, 2, 3, 4], -2, 1)", "{3}"),
    ("slice(ARRAY[1, 2, 3, 4], -2, 9)", "{3,4}"),
    ("slice(ARRAY[1, 2, 3, 4], -9, 2)", "{}"),
    ("slice(ARRAY[1, 2, 3, 4], 9, 2)", "{}"),
    ("slice(ARRAY[1, 2, 3, 4], 1, 0)", "{}"),
    ("slice(ARRAY[1, 2], NULL, 1)", "~"),
    ("sequence(1, 5)", "{1,2,3,4,5}"),
    ("sequence(5, 1)", "{5,4,3,2,1}"),
    ("sequence(1, 10, 4)", "{1,5,9}"),
    ("sequence(10, 1, -4)", "{10,6,2}"),
    ("sequence(1, NULL)", "~"),
    ("cardinality(sequence(1, 10000))", "10000"),
    (
        "sequence(DATE '2020-01-30', DATE '2020-02-02')",
        "{2020-01-30,2020-01-31,2020-02-01,2020-02-02}",
    ),
    ("CAST(ARRAY[1, NULL, 2] AS JSON)", "[1,null,2]"),
    ("CAST(ARRAY[1.5, 2.0] AS JSON)", "[1.5,2.0]"),
    (
        "CAST(ARRAY[1e0, 1.5e20, nan(), infinity(), 1e-7, 100e0, 1e7] AS JSON)",
        r#"[1.0,1.5E20,"NaN","Infinity",1.0E-7,100.0,1.0E7]"#,
    ),
    ("CAST(ARRAY[CAST(1.1 AS real)] AS JSON)", "[1.1]"),
    (
        "CAST(ARRAY[DATE '2020-01-02'] AS JSON)",
        r#"["2020-01-02"]"#,
    ),
    ("CAST(ARRAY[true] AS JSON)", "[true]"),
    (
        r#"CAST(ARRAY[json_parse('{"a":1}')] AS JSON)"#,
        r#"[{"a":1}]"#,
    ),
    (r#"CAST(ARRAY['é"\/'] AS JSON)"#, r#"["é\"\\/"]"#),
    ("CAST(CAST(NULL AS integer[]) AS JSON)", "~"),
    ("CAST(ARRAY[ARRAY[1], NULL] AS JSON)", "[[1],null]"),
    (
        "CAST(ARRAY[TIMESTAMP '2020-01-02 03:04:05.1'] AS JSON)",
        r#"["2020-01-02 03:04:05.100"]"#,
    ),
    ("CAST(1 AS JSON)", "1"),
    ("CAST(1.50 AS JSON)", "1.50"),
    ("CAST(1.5e20 AS JSON)", "1.5E20"),
    ("CAST(true AS JSON)", "true"),
    ("CAST(DATE '2020-01-01' AS JSON)", r#""2020-01-01""#),
    ("CAST(NULL AS JSON)", "~"),
    ("CAST(json_parse('[1]') AS JSON)", "[1]"),
];

#[tokio::test]
async fn array_functions_match_trino() {
    let c = connect().await;
    let mut wrong = Vec::new();
    for (expression, expected) in VALUES {
        let got = rows(&c, &format!("SELECT {expression}")).await;
        if got != [*expected] {
            wrong.push(format!("{expression}: {got:?}, expected {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn array_functions_read_columns() {
    let c = connect().await;
    check(
        &c,
        &[
            (
                "SELECT id, cardinality(tags), cardinality(attrs), element_at(attrs, 'y'), \
                 element_at(tags, -1) FROM t",
                &["1|2|2|2|b", "2|0|0|~|~", "3|~|~|~|~", "4|1|2|~|~"],
            ),
            (
                "SELECT id, contains(tags, 'a'), array_position(map_keys(attrs), 'x') FROM t",
                &["1|t|1", "2|f|0", "3|~|~", "4|~|2"],
            ),
            (
                "SELECT id FROM t WHERE contains(map_values(attrs), id)",
                &["1", "4"],
            ),
            (
                "SELECT id, map_entries(attrs), CAST(attrs AS JSON) FROM t WHERE id IN (3, 4)",
                &[
                    "3|~|~",
                    r#"4|[{"key":"y","value":null},{"key":"x","value":4}]|{"x":4,"y":null}"#,
                ],
            ),
            (
                "SELECT CAST(addr AS JSON), CAST(items AS JSON), CAST(codes AS JSON) FROM t \
                 WHERE id = 1",
                &[
                    r#"{"City":"TPE","geo":{"lat":25.5,"tags":["n"]}}|[{"sku":"s1","qty":1},{"sku":"s\"2","qty":null}]|{"1":"one","2":"two"}"#,
                ],
            ),
            (
                "SELECT json_extract_scalar(CAST(addr AS JSON), '$.geo.lat') FROM t WHERE id < 3",
                &["25.5", "~"],
            ),
            (
                "SELECT id, slice(tags, 1, id), array_sort(array_distinct(tags)) FROM t WHERE id < 4",
                &["1|{a}|{a,b}", "2|{}|{}", "3|~|~"],
            ),
            (
                "SELECT id, x FROM t, UNNEST(sequence(1, id)) AS u(x) WHERE id = 3",
                &["3|1", "3|2", "3|3"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn array_functions_refuse_other_arguments() {
    let c = connect().await;
    for (expression, expected) in [
        ("element_at(ARRAY[1, 2], 0)", "SQL array indices start at 1"),
        ("slice(ARRAY[1, 2], 0, 1)", "SQL array indices start at 1"),
        (
            "slice(ARRAY[1, 2], 1, -1)",
            "length must be greater than or equal to 0",
        ),
        ("sequence(1, 10, 0)", "step must not be zero"),
        ("sequence(1, 10, -1)", "stop value should be greater"),
        ("sequence(1, 10001)", "not have more than 10000 entries"),
        ("sequence(1, 'a')", "sequence takes two integers"),
        (
            "sequence(-9223372036854775807, 9223372036854775807)",
            "not have more than 10000 entries",
        ),
        (
            "cardinality(1)",
            "cardinality takes an array or a map, not Int64",
        ),
        (
            "cardinality(ARRAY[1], 2)",
            "cardinality takes 1 argument(s), got 2",
        ),
        // These gave the text of the arrays, joined.
        ("ARRAY[1, 2] || ARRAY[3]", "concat does not take an array"),
        ("reverse(ARRAY[1, 2])", "reverse does not take an array"),
        ("map_keys(ARRAY[1])", "map_keys takes a map"),
        (
            "element_at(ARRAY[1], 1.0)",
            "element_at takes an integer here",
        ),
        (
            "array_sort(ARRAY[json_parse('1')])",
            "array_sort cannot order",
        ),
        (
            "array_distinct(ARRAY[attrs]) FROM t",
            "array_distinct cannot compare",
        ),
        ("CAST('{}' AS JSON)", "use json_parse"),
    ] {
        let message = error(&c, &format!("SELECT {expression}")).await;
        assert!(message.contains(expected), "{expression}: {message}");
    }
}

#[tokio::test]
async fn parameters_take_the_type_of_the_array() {
    let c = connect().await;
    let one = |sql: &'static str| {
        let c = &c;
        async move {
            c.prepare(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        }
    };
    let statement = one("SELECT id FROM t WHERE contains(tags, $1)").await;
    let found = c.query(&statement, &[&"b"]).await.unwrap();
    assert_eq!(found.iter().map(|r| r.get(0)).collect::<Vec<i64>>(), [1]);
    let statement = one("SELECT element_at(attrs, $1) FROM t WHERE id = 4").await;
    let found = c.query(&statement, &[&"x"]).await.unwrap();
    assert_eq!(found[0].get::<_, Option<i64>>(0), Some(4));
}
