//! Client-declared FLOAT4/FLOAT8 parameters over the Extended Query protocol:
//! the declared width survives Describe and Execute, binary and text values
//! match PostgreSQL's numeric range rules, and negative zero keeps its sign.

use tokio_postgres::types::{Format, IsNull, ToSql, Type};
use tokio_postgres::Client;

use crate::support::{empty_state, pg_connect, pg_server};

async fn client() -> Client {
    let port = pg_server(empty_state(), std::convert::identity).await;
    pg_connect(port, "user=test dbname=memory").await
}

/// A parameter sent in text format while the statement declares its type.
#[derive(Debug)]
struct TextParam(&'static str);

impl ToSql for TextParam {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut tokio_postgres::types::private::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }

    tokio_postgres::types::to_sql_checked!();
}

fn db_code(err: &tokio_postgres::Error) -> &str {
    err.as_db_error()
        .unwrap_or_else(|| panic!("expected a server error, got {err:?}"))
        .code()
        .code()
}

#[tokio::test]
async fn declared_float8_keeps_its_type_and_binary_result() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT $1 AS v", &[Type::FLOAT8])
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[Type::FLOAT8]);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT8);
    let row = client.query_one(&stmt, &[&1.25f64]).await.unwrap();
    assert_eq!(row.get::<_, f64>(0).to_bits(), 1.25f64.to_bits());

    let stmt = client
        .prepare_typed("SELECT CAST($1 AS DOUBLE PRECISION)", &[Type::FLOAT8])
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[Type::FLOAT8]);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT8);
    let row = client.query_one(&stmt, &[&1e30f64]).await.unwrap();
    assert_eq!(row.get::<_, f64>(0).to_bits(), 1e30f64.to_bits());
}

#[tokio::test]
async fn declared_float4_keeps_its_type_and_binary_result() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT $1 AS v", &[Type::FLOAT4])
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[Type::FLOAT4]);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT4);
    let row = client.query_one(&stmt, &[&1.25f32]).await.unwrap();
    assert_eq!(row.get::<_, f32>(0).to_bits(), 1.25f32.to_bits());

    let stmt = client
        .prepare_typed("SELECT CAST($1 AS REAL)", &[Type::FLOAT4])
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[Type::FLOAT4]);
    assert_eq!(stmt.columns()[0].type_(), &Type::FLOAT4);
    let row = client.query_one(&stmt, &[&1e34f32]).await.unwrap();
    assert_eq!(row.get::<_, f32>(0).to_bits(), 1e34f32.to_bits());
}

#[tokio::test]
async fn binary_negative_zero_keeps_its_sign() {
    let client = client().await;

    for sql in ["SELECT $1 AS v", "SELECT CAST($1 AS DOUBLE PRECISION)"] {
        let stmt = client.prepare_typed(sql, &[Type::FLOAT8]).await.unwrap();
        let row = client.query_one(&stmt, &[&-0.0f64]).await.unwrap();
        let value = row.get::<_, f64>(0);
        assert!(value == 0.0 && value.is_sign_negative(), "{sql}: {value:?}");
    }

    for sql in ["SELECT $1 AS v", "SELECT CAST($1 AS REAL)"] {
        let stmt = client.prepare_typed(sql, &[Type::FLOAT4]).await.unwrap();
        let row = client.query_one(&stmt, &[&-0.0f32]).await.unwrap();
        let value = row.get::<_, f32>(0);
        assert!(value == 0.0 && value.is_sign_negative(), "{sql}: {value:?}");
    }
}

#[tokio::test]
async fn text_float_out_of_range_is_22003() {
    let client = client().await;

    for (sql, ty, text) in [
        ("SELECT CAST($1 AS REAL)", Type::FLOAT4, "1e-60"),
        (
            "SELECT CAST($1 AS DOUBLE PRECISION)",
            Type::FLOAT8,
            "1e-500",
        ),
        ("SELECT CAST($1 AS REAL)", Type::FLOAT4, "1e40"),
        ("SELECT CAST($1 AS DOUBLE PRECISION)", Type::FLOAT8, "1e500"),
    ] {
        let stmt = client
            .prepare_typed(sql, std::slice::from_ref(&ty))
            .await
            .unwrap();
        let err = client
            .query_one(&stmt, &[&TextParam(text)])
            .await
            .expect_err(&format!("{sql} with {text}"));
        assert_eq!(db_code(&err), "22003", "{sql} with {text}: {err:?}");
    }

    let stmt = client
        .prepare_typed("SELECT CAST($1 AS DOUBLE PRECISION)", &[Type::FLOAT8])
        .await
        .unwrap();
    let err = client
        .query_one(&stmt, &[&TextParam("not a float")])
        .await
        .expect_err("invalid float text");
    assert_eq!(db_code(&err), "22P02", "{err:?}");
}

#[tokio::test]
async fn text_float_parameters_match_binary_values() {
    let client = client().await;

    let stmt = client
        .prepare_typed("SELECT CAST($1 AS REAL)", &[Type::FLOAT4])
        .await
        .unwrap();
    let row = client
        .query_one(&stmt, &[&TextParam("1e34")])
        .await
        .unwrap();
    assert_eq!(row.get::<_, f32>(0).to_bits(), 1e34f32.to_bits());

    let stmt = client
        .prepare_typed("SELECT CAST($1 AS DOUBLE PRECISION)", &[Type::FLOAT8])
        .await
        .unwrap();
    let row = client
        .query_one(&stmt, &[&TextParam("1e30")])
        .await
        .unwrap();
    assert_eq!(row.get::<_, f64>(0).to_bits(), 1e30f64.to_bits());

    let row = client
        .query_one(&stmt, &[&TextParam("-0.0")])
        .await
        .unwrap();
    let value = row.get::<_, f64>(0);
    assert!(value == 0.0 && value.is_sign_negative(), "{value:?}");

    let row = client.query_one(&stmt, &[&TextParam("NaN")]).await.unwrap();
    assert!(row.get::<_, f64>(0).is_nan());

    for (text, negative) in [("Infinity", false), ("-Infinity", true)] {
        let row = client.query_one(&stmt, &[&TextParam(text)]).await.unwrap();
        let value = row.get::<_, f64>(0);
        assert!(value.is_infinite() && (value < 0.0) == negative);
    }
}
