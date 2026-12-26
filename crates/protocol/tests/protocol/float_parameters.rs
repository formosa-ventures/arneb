//! FLOAT4 and FLOAT8 parameters over the Extended Query protocol.

use tokio_postgres::error::SqlState;
use tokio_postgres::types::{Kind, Type};
use tokio_postgres::Client;

use crate::support::{empty_state, pg_connect, pg_server, TextParam};

async fn client() -> Client {
    let port = pg_server(empty_state(), std::convert::identity).await;

    pg_connect(port, "user=test dbname=memory").await
}

// Parse uses OID 0 to request inference. Type::UNKNOWN has OID 705.
fn unspecified() -> Type {
    Type::new("unspecified".into(), 0, Kind::Simple, String::new())
}

#[tokio::test]
async fn declared_float_widths_survive_describe_and_bind() {
    let client = client().await;
    let types = [Type::FLOAT4, Type::FLOAT8];

    let stmt = client
        .prepare_typed("SELECT $1 AS x, $2 AS y", &types)
        .await
        .unwrap();

    assert_eq!(stmt.params(), &types);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT4);
    assert_eq!(stmt.columns()[1].type_(), &Type::FLOAT8);

    let row = client
        .query_one(&stmt, &[&None::<f32>, &None::<f64>])
        .await
        .unwrap();

    assert_eq!(row.get::<_, Option<f32>>(0), None);
    assert_eq!(row.get::<_, Option<f64>>(1), None);
}

#[tokio::test]
async fn float_limits_round_trip_in_both_formats() {
    let client = client().await;
    let types = [Type::FLOAT4, Type::FLOAT8];

    for sql in [
        "SELECT $1 AS x, $2 AS y",
        "SELECT CAST($1 AS REAL), CAST($2 AS DOUBLE PRECISION)",
    ] {
        let stmt = client.prepare_typed(sql, &types).await.unwrap();

        for (x, y, text_x, text_y) in [
            (1e34f32, 1e30f64, "1e34", "1e30"),
            (f32::MAX, f64::MAX, "3.4028235e38", "1.7976931348623157e308"),
            (
                -f32::MAX,
                -f64::MAX,
                "-3.4028235e38",
                "-1.7976931348623157e308",
            ),
            (1e-40, 1e-310, "1e-40", "1e-310"),
            (f32::from_bits(1), f64::from_bits(1), "1e-45", "5e-324"),
            (-0.0, -0.0, "-0.0", "-0.0"),
            (-0.0, -0.0, "-0e-60", "-0.0e500"),
        ] {
            let binary = client.query_one(&stmt, &[&x, &y]).await.unwrap();

            let text = client
                .query_one(&stmt, &[&TextParam(text_x), &TextParam(text_y)])
                .await
                .unwrap();

            for row in [binary, text] {
                assert_eq!(
                    row.get::<_, f32>(0).to_bits(),
                    x.to_bits(),
                    "{sql}: {text_x}"
                );
                assert_eq!(
                    row.get::<_, f64>(1).to_bits(),
                    y.to_bits(),
                    "{sql}: {text_y}"
                );
            }
        }
    }
}

#[tokio::test]
async fn explicit_cast_changes_only_the_result_type() {
    let client = client().await;

    let stmt = client
        .prepare_typed(
            "SELECT $1::double precision, $2::real",
            &[Type::FLOAT4, Type::FLOAT8],
        )
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::FLOAT4, Type::FLOAT8]);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT8);
    assert_eq!(stmt.columns()[1].type_(), &Type::FLOAT4);

    let row = client.query_one(&stmt, &[&0.1f32, &0.2f64]).await.unwrap();

    assert_eq!(row.get::<_, f64>(0), f64::from(0.1f32));
    assert_eq!(row.get::<_, f32>(1), 0.2f32);
}

#[tokio::test]
async fn declared_float_guides_binary_parameter_inference() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT $1 = $2", &[Type::FLOAT4])
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::FLOAT4, Type::FLOAT4]);

    let row = client.query_one(&stmt, &[&0.1f32, &0.1f32]).await.unwrap();

    assert!(row.get::<_, bool>(0));
}

#[tokio::test]
async fn float_sum_infers_the_unspecified_operand_and_result() {
    let client = client().await;

    for types in [[Type::FLOAT8, unspecified()], [unspecified(), Type::FLOAT8]] {
        let stmt = client
            .prepare_typed("SELECT $1 + $2", &types)
            .await
            .unwrap();

        assert_eq!(stmt.params(), &[Type::FLOAT8, Type::FLOAT8]);
        assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT8);

        let row = client.query_one(&stmt, &[&1.25f64, &2.5f64]).await.unwrap();

        assert_eq!(row.get::<_, f64>(0), 3.75);
    }
}

#[tokio::test]
async fn text_float_and_inferred_binary_operand_share_the_declared_width() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT $1 + $2", &[Type::FLOAT4, Type::UNKNOWN])
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::FLOAT4, Type::FLOAT4]);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT4);

    let row = client
        .query_one(&stmt, &[&TextParam("1.25"), &2.5f32])
        .await
        .unwrap();

    assert_eq!(row.get::<_, f32>(0), 3.75);
}

#[tokio::test]
async fn inferred_float_text_uses_the_described_range() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT $1 + $2", &[Type::FLOAT4, unspecified()])
        .await
        .unwrap();

    assert_eq!(stmt.params(), &[Type::FLOAT4, Type::FLOAT4]);

    let row = client
        .query_one(&stmt, &[&1.25f32, &TextParam("2.5")])
        .await
        .unwrap();

    assert_eq!(row.get::<_, f32>(0), 3.75);

    let err = client
        .query_one(&stmt, &[&1.25f32, &TextParam("1e40")])
        .await
        .unwrap_err();

    assert_eq!(err.code(), Some(&SqlState::NUMERIC_VALUE_OUT_OF_RANGE));
}

#[tokio::test]
async fn unspecified_and_integer_parameters_keep_their_inferred_types() {
    let client = client().await;

    for ty in [unspecified(), Type::INT4] {
        let stmt = client
            .prepare_typed("SELECT $1 = CAST(42 AS INTEGER)", &[ty])
            .await
            .unwrap();

        assert_eq!(stmt.params(), &[Type::INT4]);
        assert_eq!(stmt.columns()[0].type_(), &Type::BOOL);

        let row = client.query_one(&stmt, &[&42i32]).await.unwrap();

        assert!(row.get::<_, bool>(0));
    }
}

#[tokio::test]
async fn invalid_float_text_and_range_errors_have_distinct_sqlstates() {
    let client = client().await;

    for (ty, underflow, overflow) in [
        (Type::FLOAT4, "1e-60", "1e40"),
        (Type::FLOAT8, "1e-500", "1e500"),
    ] {
        let stmt = client.prepare_typed("SELECT $1", &[ty]).await.unwrap();

        for (text, code) in [
            (underflow, SqlState::NUMERIC_VALUE_OUT_OF_RANGE),
            (overflow, SqlState::NUMERIC_VALUE_OUT_OF_RANGE),
            ("not a float", SqlState::INVALID_TEXT_REPRESENTATION),
        ] {
            let err = client
                .query_one(&stmt, &[&TextParam(text)])
                .await
                .unwrap_err();

            assert_eq!(err.code(), Some(&code), "{text}: {err}");
        }
    }
}

#[tokio::test]
async fn explicit_infinity_and_nan_are_valid_float_inputs() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT $1, $2", &[Type::FLOAT4, Type::FLOAT8])
        .await
        .unwrap();

    for (text, value) in [("Infinity", f32::INFINITY), ("-inf", f32::NEG_INFINITY)] {
        let binary = client
            .query_one(&stmt, &[&value, &f64::from(value)])
            .await
            .unwrap();

        let text = client
            .query_one(&stmt, &[&TextParam(text), &TextParam(text)])
            .await
            .unwrap();

        for row in [binary, text] {
            assert_eq!(row.get::<_, f32>(0), value);
            assert_eq!(row.get::<_, f64>(1), f64::from(value));
        }
    }

    let binary = client
        .query_one(&stmt, &[&f32::NAN, &f64::NAN])
        .await
        .unwrap();

    let text = client
        .query_one(&stmt, &[&TextParam("NaN"), &TextParam("NaN")])
        .await
        .unwrap();

    for row in [binary, text] {
        assert!(row.get::<_, f32>(0).is_nan());
        assert!(row.get::<_, f64>(1).is_nan());
    }
}
