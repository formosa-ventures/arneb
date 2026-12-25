//! A correlated EXISTS whose extra condition reads only the outer
//! query's columns, or none: the semi join then needs no column of the
//! subquery beside the key, only whether there is a row.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::support::State;

fn table(names: [&str; 2], rows: &[[Option<i32>; 2]]) -> MemoryTable {
    let fields = names.map(|n| Field::new(n, ArrowDataType::Int32, true));
    let columns = [0, 1].map(|c| {
        let values: Int32Array = rows.iter().map(|row| row[c]).collect();
        Arc::new(values) as ArrayRef
    });
    let schema = Arc::new(Schema::new(fields.to_vec()));
    let batch = RecordBatch::try_new(schema, columns.to_vec()).unwrap();
    let info = names.map(|name| ColumnInfo {
        name: name.to_string(),
        data_type: DataType::Int32,
        nullable: true,
    });
    MemoryTable::new(info.to_vec(), vec![batch])
}

/// - `f(k, v)`: (1, 10), (2, 20), (3, 30), (4, NULL), (NULL, 10)
/// - `y(id, w)`: ids 1, 1, 3, 4 and NULL
fn state() -> State {
    let schema = Arc::new(MemorySchema::new());
    let f = [
        [Some(1), Some(10)],
        [Some(2), Some(20)],
        [Some(3), Some(30)],
        [Some(4), None],
        [None, Some(10)],
    ];
    let y = [
        [Some(1), Some(0)],
        [Some(1), Some(1)],
        [Some(3), Some(2)],
        [Some(4), Some(3)],
        [None, Some(4)],
    ];
    schema.register_table("f", Arc::new(table(["k", "v"], &f)));
    schema.register_table("y", Arc::new(table(["id", "w"], &y)));
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let manager = CatalogManager::new("memory", "default");
    manager.register_catalog("memory", catalog.clone());
    let registry = ConnectorRegistry::new();
    let factory = MemoryConnectorFactory::new(catalog, "default");
    registry.register("memory", Arc::new(factory));
    (Arc::new(manager), Arc::new(registry))
}

/// The first column of `sql`, sorted; NULL comes first.
async fn ids((cm, cr): &State, sql: &str) -> Result<Vec<Option<i32>>, String> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, cm, cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let mut ids: Vec<Option<i32>> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            column.iter().collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    Ok(ids)
}

#[tokio::test]
async fn a_condition_on_the_outer_row_alone_decides_with_the_key() {
    let state = state();
    let exists = "EXISTS (SELECT 1 FROM y WHERE y.id = f.k AND ({c}))";
    // (condition, ids whose row passes it and has a match)
    for (condition, matched) in [
        ("f.k < 3", vec![1]),
        ("f.v > 5", vec![1, 3]),
        ("f.v > 5 AND f.k <> 3", vec![1]),
        ("f.v IS NULL", vec![4]),
        ("f.v > 99", vec![]),
        ("f.k < 3 OR f.v = 30", vec![1, 3]),
        ("1 = 1", vec![1, 3, 4]),
        ("1 = 2", vec![]),
        // Beside a condition that does read the subquery's row.
        ("f.v > 5 AND y.w > 0", vec![1, 3]),
    ] {
        let test = exists.replace("{c}", condition);
        let some: Vec<Option<i32>> = matched.iter().copied().map(Some).collect();
        let none: Vec<Option<i32>> = [None, Some(1), Some(2), Some(3), Some(4)]
            .into_iter()
            .filter(|id| !some.contains(id))
            .collect();
        for (sql, want) in [
            (format!("SELECT f.k FROM f WHERE {test}"), &some),
            (format!("SELECT f.k FROM f WHERE NOT {test}"), &none),
        ] {
            assert_eq!(ids(&state, &sql).await.as_ref(), Ok(want), "{sql}");
        }
    }
}
