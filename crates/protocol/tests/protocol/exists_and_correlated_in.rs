//! EXISTS and IN subqueries in WHERE that are tied to the outer row by more
//! than one equality, by something else or not at all, and what may stand in
//! them. Expected rows were taken from Trino 484.

use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;

use arneb_catalog::CatalogManager;
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

/// `id` of the rows of `o` that `condition`, which may read `i`, keeps.
async fn run(condition: &str) -> Result<Vec<i64>, String> {
    let sql = format!(
        "WITH o(id, x, y) AS (VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2), \
                 (4, CAST(NULL AS INTEGER), 2), (5, 50, 3)), \
              i(k, x, y) AS (VALUES (1, 10, 1), (2, 10, 1), (3, 30, 1), \
                 (4, CAST(NULL AS INTEGER), 2), (5, 30, 2), (6, 7, 4)) \
         SELECT id FROM o WHERE {condition} ORDER BY id"
    );
    let catalog = Arc::new(CatalogManager::new("memory", "default"));
    let registry = Arc::new(ConnectorRegistry::new());
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_, batches) =
        arneb_protocol::__private::execute_query(&sql, &catalog, &registry, None, &pool)
            .await
            .map_err(|e| e.to_string())?;
    let ids = |batch: &RecordBatch| {
        batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    };
    Ok(batches.iter().flat_map(ids).collect())
}

async fn outer_ids(condition: &str) -> Vec<i64> {
    run(condition)
        .await
        .unwrap_or_else(|e| panic!("{condition}: {e}"))
}

#[tokio::test]
async fn several_equalities() {
    for (condition, ids) in [
        (
            "EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.y = o.y)",
            &[1, 3][..],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.y = o.y)",
            &[2, 4, 5][..],
        ),
        (
            "EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.y = o.y AND i.k <> o.id)",
            &[1, 3][..],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.y = o.y AND i.k <> o.id)",
            &[2, 4, 5][..],
        ),
        (
            "EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.y = o.y) OR o.id = 5",
            &[1, 3, 5][..],
        ),
        (
            "EXISTS (SELECT 1 FROM i WHERE i.y = o.y + 1)",
            &[1, 2, 5][..],
        ),
    ] {
        assert_eq!(outer_ids(condition).await, ids, "{condition}");
    }
}

#[tokio::test]
async fn no_equality() {
    for (condition, ids) in [
        ("EXISTS (SELECT 1 FROM i WHERE i.x > o.x)", &[1, 2][..]),
        (
            "NOT EXISTS (SELECT 1 FROM i WHERE i.x > o.x)",
            &[3, 4, 5][..],
        ),
        (
            "EXISTS (SELECT 1 FROM i WHERE i.x = o.x OR i.y = o.id)",
            &[1, 2, 3, 4][..],
        ),
        (
            "EXISTS (SELECT 1 FROM i WHERE i.x IS NOT DISTINCT FROM o.x)",
            &[1, 3, 4][..],
        ),
        ("EXISTS (SELECT 1 FROM i WHERE o.y = 2)", &[3, 4][..]),
        ("EXISTS (SELECT 1 WHERE o.y = 2)", &[3, 4][..]),
        ("NOT EXISTS (SELECT 1 WHERE o.x > 20)", &[1, 2, 4][..]),
    ] {
        assert_eq!(outer_ids(condition).await, ids, "{condition}");
    }
}

#[tokio::test]
async fn not_correlated() {
    for (condition, ids) in [
        ("EXISTS (SELECT 1 FROM i)", &[1, 2, 3, 4, 5][..]),
        ("EXISTS (SELECT 1 FROM i WHERE k > 6)", &[][..]),
        (
            "NOT EXISTS (SELECT 1 FROM i WHERE k > 6)",
            &[1, 2, 3, 4, 5][..],
        ),
        (
            "EXISTS (SELECT y FROM i GROUP BY y HAVING count(*) > 2)",
            &[1, 2, 3, 4, 5][..],
        ),
        (
            "EXISTS (SELECT k FROM i WHERE k > 6 UNION ALL SELECT 1)",
            &[1, 2, 3, 4, 5][..],
        ),
        (
            "EXISTS (WITH j AS (SELECT k FROM i WHERE k = 6) SELECT 1 FROM j) AND o.id > 3",
            &[4, 5][..],
        ),
        ("EXISTS (VALUES 1) AND o.id < 2", &[1][..]),
    ] {
        assert_eq!(outer_ids(condition).await, ids, "{condition}");
    }
}

#[tokio::test]
async fn what_the_subquery_selects() {
    for (condition, ids) in [
        (
            "EXISTS (SELECT count(*) FROM i WHERE i.x = o.x)",
            &[1, 2, 3, 4, 5][..],
        ),
        ("NOT EXISTS (SELECT max(k) FROM i WHERE i.x = o.x)", &[][..]),
        (
            "EXISTS (SELECT DISTINCT i.k FROM i WHERE i.x = o.x)",
            &[1, 3][..],
        ),
        (
            "EXISTS (SELECT i.k FROM i WHERE i.x = o.x ORDER BY i.k LIMIT 1)",
            &[1, 3][..],
        ),
        (
            "EXISTS (SELECT i.y FROM i WHERE i.x = o.x GROUP BY i.y)",
            &[1, 3][..],
        ),
        (
            "EXISTS (SELECT i.y FROM i WHERE i.x = o.x GROUP BY i.y HAVING count(*) > 1)",
            &[1][..],
        ),
        (
            "NOT EXISTS (SELECT i.y FROM i WHERE i.x = o.x GROUP BY i.y HAVING count(*) > 1)",
            &[2, 3, 4, 5][..],
        ),
        (
            "EXISTS (WITH j AS (SELECT x FROM i WHERE k > 2) SELECT 1 FROM j WHERE j.x = o.x)",
            &[3][..],
        ),
    ] {
        assert_eq!(outer_ids(condition).await, ids, "{condition}");
    }
}

#[tokio::test]
async fn correlated_in() {
    for (condition, ids) in [
        ("o.x IN (SELECT i.x FROM i WHERE i.y = o.y)", &[1, 3][..]),
        (
            "o.x NOT IN (SELECT i.x FROM i WHERE i.y = o.y)",
            &[2, 5][..],
        ),
        (
            "NOT (o.x IN (SELECT i.x FROM i WHERE i.y = o.y))",
            &[2, 5][..],
        ),
        (
            "o.x NOT IN (SELECT i.x FROM i WHERE i.y = o.y AND i.x IS NOT NULL)",
            &[2, 5][..],
        ),
        ("o.x IN (SELECT i.x FROM i WHERE i.k > o.id)", &[1, 3][..]),
        ("o.x NOT IN (SELECT i.x FROM i WHERE i.k > o.id)", &[5][..]),
        (
            "o.x IN (SELECT i.x FROM i WHERE i.y = o.y) OR o.id = 4",
            &[1, 3, 4][..],
        ),
        (
            "NOT (o.x NOT IN (SELECT i.x FROM i WHERE i.y = o.y) AND o.id < 3)",
            &[1, 3, 4, 5][..],
        ),
        // Trino 484 does not run the next two.
        (
            "o.x + 1 IN (SELECT i.x + o.y FROM i WHERE i.y = o.y)",
            &[1][..],
        ),
        (
            "o.x IN (SELECT i.x FROM i WHERE i.y = o.y GROUP BY i.x HAVING count(*) > 1)",
            &[1][..],
        ),
        ("id IN (SELECT k FROM i WHERE x = o.x)", &[1, 3][..]),
    ] {
        assert_eq!(outer_ids(condition).await, ids, "{condition}");
    }
}

#[tokio::test]
async fn subqueries_inside() {
    for (condition, ids) in [
        ("EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.k IN (SELECT id FROM o))", &[1, 3][..]),
        ("EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND EXISTS (SELECT 1 FROM i j WHERE j.x = i.x AND j.k <> i.k))", &[1, 3][..]),
        ("EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.k > (SELECT min(k) FROM i) + 1)", &[3][..]),
    ] {
        assert_eq!(outer_ids(condition).await, ids, "{condition}");
    }
}

#[tokio::test]
async fn what_is_not_supported_is_an_error() {
    for condition in [
        "EXISTS (SELECT 1 FROM i WHERE i.x = o.x LIMIT 0)",
        "EXISTS (SELECT 1 FROM i WHERE i.x = o.x OFFSET 1)",
        "EXISTS (SELECT 1 FROM i WHERE i.x = o.x HAVING count(*) = 0)",
        "EXISTS (SELECT y FROM i WHERE i.x > o.x GROUP BY y HAVING count(*) > 1)",
        "o.x IN (SELECT max(i.x) FROM i WHERE i.y = o.y)",
        "o.x IN (SELECT i.x FROM i WHERE i.y = o.y LIMIT 1)",
        "EXISTS (SELECT 1 FROM i WHERE i.k = 1 AND EXISTS (SELECT 1 FROM i j WHERE j.x = o.x))",
    ] {
        let error = run(condition).await.expect_err(condition);
        assert!(
            error.contains("correlated subquery"),
            "{condition}: {error}"
        );
    }
}
