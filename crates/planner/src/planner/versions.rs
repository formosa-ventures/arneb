//! `FROM t FOR VERSION AS OF ...` and `FROM t FOR TIMESTAMP AS OF ...`: the
//! scan of a past version of a table.

use std::sync::Arc;

use arneb_catalog::{TableProvider, TableStatistics, TableVersion, TABLE_VERSION_PROPERTY};
use arneb_common::error::{CatalogError, ExecutionError, PlanError};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference, TimeUnit};
use arneb_sql_parser::ast;

use super::{apply_table_column_aliases, parameter_index, PlanningContext, Qualifier};
use super::{views::coerce_types, QueryPlanner};
use crate::analyzer::type_coercion::walk_expr;
use crate::{LogicalPlan, PlanExpr};

/// Computes an expression that reads no column.
pub type ConstantEvaluator = fn(&PlanExpr) -> Result<ScalarValue, ExecutionError>;

/// Statistics of all versions a statement reads, by table. The cost
/// model knows a table by its name only, so of several versions the largest
/// counts: they are estimates, and too small a build side costs more than too
/// large a one.
#[derive(Debug, Default, Clone)]
pub(super) struct VersionStats(crate::CatalogStats);

impl VersionStats {
    pub(super) fn into_catalog_stats(self) -> crate::CatalogStats {
        self.0
    }

    /// Prefer more rows, then more bytes. If both estimates tie, only
    /// statistics shared by all tied snapshots can describe the table.
    pub(super) fn add(&mut self, table: &TableReference, mut stats: TableStatistics) {
        if let Some(known) = self.0.get(table) {
            let previous = (known.row_count, known.size_bytes);
            let candidate = (stats.row_count, stats.size_bytes);

            match previous.cmp(&candidate) {
                std::cmp::Ordering::Greater => return,
                std::cmp::Ordering::Equal => {
                    stats.columns.retain(
                        |name: &String, column: &mut arneb_catalog::ColumnStatistics| {
                            known.columns.get(name) == Some(column)
                        },
                    );
                }
                std::cmp::Ordering::Less => {}
            }
        }

        self.0.insert(table.clone(), stats);
    }
}

/// What a `FOR ... AS OF` clause asks for.
enum Asked {
    Version(TableVersion),
    /// A parameter that has no value yet: the statement is only described.
    Unbound,
}

/// The error for `name`, which is `what` and has no versions.
pub(super) fn not_kept(name: &str, what: &str) -> PlanError {
    PlanError::UnsupportedExpression {
        message: format!("FOR VERSION / TIMESTAMP AS OF on {name}: {what} has no versions to read"),
        location: None,
    }
}

impl QueryPlanner<'_> {
    /// The scan of `provider`, the table `name`, as it was at `version`.
    pub(super) async fn plan_table_version(
        &self,
        name: &TableReference,
        provider: Arc<dyn TableProvider>,
        version: &ast::TableVersion,
        alias: Option<&str>,
        column_aliases: &[String],
    ) -> Result<(LogicalPlan, PlanningContext), PlanError> {
        if provider.view().is_some() {
            return Err(not_kept(&name.to_string(), "a view"));
        }
        let table = self.catalog.qualify_table_reference(name);
        let (provider, properties) = match self.asked_version(version).await? {
            // The columns can turn out to be others once there is a value.
            Asked::Unbound => {
                let properties = provider.properties();
                (provider, properties)
            }
            Asked::Version(version) => {
                let past = provider
                    .at_version(&version)
                    .map_err(|e| match e {
                        CatalogError::VersionNotFound(why) => PlanError::TableVersion(why),
                        CatalogError::Unavailable(why) => PlanError::SourceUnavailable(why),
                        CatalogError::TableUnreadable(why) => PlanError::TableUnreadable(why),
                        other => PlanError::TableVersion(other.to_string()),
                    })?
                    .ok_or_else(|| {
                        not_kept(&name.to_string(), "this kind of table, as Arneb reads it,")
                    })?;

                self.record_scan_stats(&table, past.as_ref());

                let mut properties = past.properties();
                properties.insert(TABLE_VERSION_PROPERTY.to_string(), version.to_string());
                (past, properties)
            }
        };
        let plan = LogicalPlan::TableScan {
            table,
            schema: provider.schema(),
            alias: alias.map(str::to_string),
            properties,
            dynamic_filters_consumed: Vec::new(),
        };
        let plan = apply_table_column_aliases(plan, column_aliases, alias.unwrap_or(&name.table))?;
        let qualifier = match alias {
            Some(alias) => Qualifier::from(alias),
            None => self.table_qualifier(name),
        };
        let mut ctx = PlanningContext::new();
        ctx.add_table_columns(Some(qualifier), &plan.schema());
        Ok((plan, ctx))
    }

    async fn asked_version(&self, version: &ast::TableVersion) -> Result<Asked, PlanError> {
        let (clause, expr) = match version {
            ast::TableVersion::Version(e) => ("FOR VERSION AS OF", e),
            ast::TableVersion::Timestamp(e) => ("FOR TIMESTAMP AS OF", e),
        };
        let expr = self.constant(clause, expr).await?;
        if let (true, Some(index)) = (self.describing, parameter_index(&expr)) {
            if let Ok(mut params) = self.literal_params.lock() {
                params.entry(index).or_insert(match version {
                    ast::TableVersion::Version(_) => DataType::Int64,
                    ast::TableVersion::Timestamp(_) => DataType::Timestamp {
                        unit: TimeUnit::Microsecond,
                        timezone: None,
                    },
                });
            }
            return Ok(Asked::Unbound);
        }
        let value = match (expr, self.evaluate_constant) {
            (PlanExpr::Literal { value, .. }, _) => value,
            (expr, Some(evaluate)) => evaluate(&expr).map_err(|e| match e {
                ExecutionError::Data { kind, message } => PlanError::Data {
                    kind,
                    message,
                    location: None,
                },
                other => PlanError::TableVersion(format!("{clause}: {other}")),
            })?,
            (_, None) => {
                return Err(PlanError::TableVersion(format!(
                    "{clause} takes a constant"
                )))
            }
        };
        let bad_type = |value: &ScalarValue, takes: &str| {
            PlanError::TableVersion(match value {
                ScalarValue::Null => format!("{clause} takes {takes}, not NULL"),
                other => format!("{clause} takes {takes}, not a {}", other.data_type()),
            })
        };
        let asked = match version {
            ast::TableVersion::Version(_) => match value {
                ScalarValue::Int32(id) => TableVersion::Id(id.into()),
                ScalarValue::Int64(id) => TableVersion::Id(id),
                ScalarValue::Utf8(name) => TableVersion::Name(name),
                other => {
                    return Err(bad_type(
                        &other,
                        "a snapshot ID or the name of a tag or branch",
                    ))
                }
            },
            ast::TableVersion::Timestamp(_) => {
                let micros = micros(&value).ok_or_else(|| {
                    bad_type(
                        &value,
                        "a DATE or TIMESTAMP, as in TIMESTAMP '2026-01-31 12:00:00'",
                    )
                })?;
                let asked = TableVersion::Timestamp(micros);
                // The state then is not known yet: another run would give
                // other rows.
                if micros > now_micros() {
                    return Err(PlanError::TableVersion(format!(
                        "{asked} is not in the past"
                    )));
                }
                asked
            }
        };
        Ok(Asked::Version(asked))
    }

    /// `expr` with its types settled, folded as far as the planner can.
    async fn constant(&self, clause: &str, expr: &ast::Expr) -> Result<PlanExpr, PlanError> {
        let planned = Box::pin(self.plan_expr(expr, &PlanningContext::new()))
            .await
            .map_err(|e| match e {
                PlanError::ColumnNotFound { name, .. } => PlanError::TableVersion(format!(
                    "{clause} takes a constant, not the column {name}"
                )),
                e => e,
            })?;
        let mut subquery = false;
        let planned = walk_expr(planned, &mut |e| {
            subquery |= matches!(e, PlanExpr::ScalarSubquery { .. });
            e
        });
        if subquery {
            return Err(PlanError::TableVersion(format!(
                "{clause} takes a constant, not a subquery"
            )));
        }
        let plan = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::OneRow),
            exprs: vec![planned],
            schema: vec![ColumnInfo {
                name: "version".to_string(),
                data_type: DataType::Null,
                nullable: true,
            }],
        };
        let LogicalPlan::Projection { mut exprs, .. } = coerce_types(plan, self.dialect)? else {
            return Err(PlanError::InternalError(
                "type coercion changed a projection into another node".to_string(),
            ));
        };
        crate::optimizer::fold_constants(exprs.remove(0))
    }
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

/// `value`, a date or timestamp, in microseconds since the epoch. Without a
/// time zone it is UTC, as everywhere else.
fn micros(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Date32(days) => Some(i64::from(*days) * 86_400_000_000),
        ScalarValue::Timestamp { value, unit, .. } => Some(match unit {
            TimeUnit::Second => value.saturating_mul(1_000_000),
            TimeUnit::Millisecond => value.saturating_mul(1_000),
            TimeUnit::Microsecond => *value,
            TimeUnit::Nanosecond => value.div_euclid(1_000),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tied_snapshots_are_independent_of_scan_order() {
        let table = TableReference::table("sales");
        let column = |ndv: u64| arneb_catalog::ColumnStatistics {
            ndv: Some(ndv),
            ..Default::default()
        };
        let snapshot = |rows: Option<u64>, bytes: Option<u64>, ndv: u64| TableStatistics {
            row_count: rows,
            size_bytes: bytes,
            columns: [("id".into(), column(ndv)), ("day".into(), column(7))].into(),
        };

        for rows in [None, Some(100)] {
            for bytes in [None, Some(800)] {
                let a = snapshot(rows, bytes, 11);
                let b = snapshot(rows, bytes, 22);
                for order in [[&a, &b], [&b, &a]] {
                    let mut versions = VersionStats::default();
                    for stats in order {
                        versions.add(&table, stats.clone());
                    }

                    let result = versions.into_catalog_stats();
                    let chosen = result.get(&table).unwrap();
                    assert_eq!(chosen.row_count, rows);
                    assert_eq!(chosen.size_bytes, bytes);
                    assert_eq!(chosen.columns, [("day".into(), column(7))].into());
                }
            }

            let smaller = snapshot(rows, Some(800), 22);
            let larger = snapshot(rows, Some(1600), 11);
            for order in [[&smaller, &larger], [&larger, &smaller]] {
                let mut versions = VersionStats::default();
                for stats in order {
                    versions.add(&table, stats.clone());
                }

                assert_eq!(versions.into_catalog_stats().get(&table), Some(&larger));
            }
        }
    }

    #[test]
    fn largest_snapshot_wins_regardless_of_scan_order() {
        let table = TableReference::table("sales");

        for counts in [
            [Some(100), Some(500), Some(200)],
            [Some(500), Some(200), Some(100)],
            [None, Some(500), None],
        ] {
            let mut versions = VersionStats::default();
            for row_count in counts {
                versions.add(
                    &table,
                    TableStatistics {
                        row_count,
                        size_bytes: row_count.map(|rows: u64| rows * 8),
                        ..Default::default()
                    },
                );
            }

            let stats = versions.into_catalog_stats();
            let chosen = stats.get(&table).unwrap();
            assert_eq!(chosen.row_count, Some(500));
            assert_eq!(chosen.size_bytes, Some(4000));
        }
    }
}
