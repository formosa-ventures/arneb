//! Query a Parquet file and an in-memory batch together, with the async API.
//!
//! ```text
//! cargo run -p arneb --example query
//! ```

use std::sync::Arc;

use arneb::{params, Connection, RecordBatch};
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::pretty::pretty_format_batches;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let orders = dir.path().join("orders.parquet");
    write_orders(&orders)?;

    let conn = Connection::open_in_memory()?;
    conn.register_parquet("orders", orders.to_str().unwrap())
        .await?;
    conn.register_batches("customers", vec![customers()?])
        .await?;

    let result = conn
        .sql(
            "SELECT c.name, count(*) AS orders, sum(o.amount) AS total \
             FROM orders o JOIN customers c ON o.customer_id = c.id \
             GROUP BY c.name ORDER BY total DESC",
        )
        .await?;
    println!("{}", pretty_format_batches(result.batches())?);

    let big_orders = conn.prepare("SELECT count(*) FROM orders WHERE amount >= $1");
    let result = big_orders.query(params![50]).await?;
    println!("{}", pretty_format_batches(result.batches())?);
    Ok(())
}

fn customers() -> Result<RecordBatch, arrow::error::ArrowError> {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["Ann", "Bo", "Cy"])),
        ],
    )
}

fn write_orders(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("customer_id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 2, 3, 3, 3])),
            Arc::new(Int64Array::from(vec![10, 90, 40, 5, 60, 70])),
        ],
    )?;
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path)?, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}
