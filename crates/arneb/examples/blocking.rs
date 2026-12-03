//! The same kind of query with the synchronous API (`blocking` feature).
//!
//! ```text
//! cargo run -p arneb --features blocking --example blocking
//! ```

use arneb::blocking::Connection;
use arneb::params;
use arrow::util::pretty::pretty_format_batches;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let sales = dir.path().join("sales.csv");
    std::fs::write(
        &sales,
        "city,amount,day\nTaipei,10.5,2026-12-01\nTainan,4.25,2026-12-01\nTaipei,7,2026-12-02\n",
    )?;

    let conn = Connection::open_in_memory()?;
    conn.register_csv("sales", sales.to_str().unwrap())?;
    let result = conn.sql("SELECT city, sum(amount) FROM sales GROUP BY city ORDER BY city")?;
    println!("{}", pretty_format_batches(result.batches())?);

    let on_day = conn.prepare("SELECT count(*) FROM sales WHERE day = $1");
    let result = on_day.query(params![arneb::Value::Date("2026-12-01".into())])?;
    println!("{}", pretty_format_batches(result.batches())?);

    let result = conn.sql(
        "WITH totals AS (SELECT city, sum(amount) AS total FROM sales GROUP BY city) \
         SELECT * FROM totals WHERE total > 10",
    )?;
    println!("{}", pretty_format_batches(result.batches())?);
    Ok(())
}
