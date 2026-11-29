use super::*;
use arneb_common::types::{DataType, ScalarValue};
use arneb_execution::TopNPushdown;
use arneb_planner::PlanExpr;
use arneb_rdbms::{Dialect, SplitRange};
use arneb_sql_parser::ast::BinaryOp;

#[derive(Debug)]
enum Queries {
    PrimaryKey(String),
    OrderedRanges(Vec<String>),
    Complete(String),
    Partial(Vec<String>),
}

#[derive(Debug)]
struct TopNSource {
    state: Arc<CatalogState>,
    table: String,
    schema: Vec<ColumnInfo>,
    kinds: Vec<(String, Kind)>,
    queries: Queries,
    limit: usize,
}

// Inclusive bounds in i128 allow strict comparisons at either BIGINT limit.
#[derive(Debug)]
struct KeyBounds {
    low: i128,
    high: i128,
}

fn integer(expr: &PlanExpr) -> Option<i128> {
    let PlanExpr::Literal { value, .. } = expr else {
        return None;
    };
    match value {
        ScalarValue::Int32(x) => Some(i128::from(*x)),
        ScalarValue::Int64(x) => Some(i128::from(*x)),
        _ => None,
    }
}

impl KeyBounds {
    fn new() -> Self {
        Self {
            low: i64::MIN.into(),
            high: i64::MAX.into(),
        }
    }

    fn constrain(&mut self, expr: &PlanExpr, key: usize) -> bool {
        // Exact filter translation has already checked these casts are lossless.
        let is_key = |mut e: &PlanExpr| {
            while let PlanExpr::Cast {
                expr,
                data_type: DataType::Int16 | DataType::Int32 | DataType::Int64,
                ..
            } = e
            {
                e = expr;
            }
            matches!(e, PlanExpr::Column { index, .. } if *index == key)
        };
        match expr {
            PlanExpr::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                let a = self.constrain(left, key);
                let b = self.constrain(right, key);
                a || b
            }
            PlanExpr::Between {
                expr,
                low,
                high,
                negated: false,
                ..
            } if is_key(expr) => {
                let (Some(lo), Some(hi)) = (integer(low), integer(high)) else {
                    return false;
                };
                self.low = self.low.max(lo);
                self.high = self.high.min(hi);
                true
            }
            PlanExpr::BinaryOp {
                left, op, right, ..
            } => {
                let (op, value) = if is_key(left) {
                    (*op, integer(right))
                } else if is_key(right) {
                    let reverse = match op {
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::GtEq => BinaryOp::LtEq,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::LtEq => BinaryOp::GtEq,
                        BinaryOp::Eq => BinaryOp::Eq,
                        _ => return false,
                    };
                    (reverse, integer(left))
                } else {
                    return false;
                };
                let Some(v) = value else { return false };
                match op {
                    BinaryOp::Gt => self.low = self.low.max(v + 1),
                    BinaryOp::GtEq => self.low = self.low.max(v),
                    BinaryOp::Lt => self.high = self.high.min(v - 1),
                    BinaryOp::LtEq => self.high = self.high.min(v),
                    BinaryOp::Eq => {
                        self.low = self.low.max(v);
                        self.high = self.high.min(v);
                    }
                    _ => return false,
                }
                true
            }
            _ => false,
        }
    }

    fn intersects(&self, range: Option<&SplitRange>) -> bool {
        self.low <= self.high
            && range.is_none_or(|r| {
                r.low.is_none_or(|lo| i128::from(lo) <= self.high)
                    && r.high.is_none_or(|hi| self.low < i128::from(hi))
            })
    }
}

pub(super) fn plan(
    source: &PostgresDataSource,
    req: &TopNPushdown<'_>,
) -> Option<Arc<dyn DataSource>> {
    if req.output_schema.len() != req.projection.len() || i64::try_from(req.limit).is_err() {
        return None;
    }
    let mut ordering = Vec::new();
    let mut indexes = Vec::new();
    for sort in req.order_by {
        let PlanExpr::Column { index, .. } = &sort.expr else {
            return None;
        };
        let remote = source.remote.columns.get(*index)?;
        if !matches!(
            (
                remote.remote_type.as_str(),
                &source.schema.get(*index)?.data_type
            ),
            ("int2", DataType::Int16) | ("int4", DataType::Int32) | ("int8", DataType::Int64)
        ) {
            return None;
        }
        ordering.push(format!(
            "{} {} NULLS {}",
            PostgresDialect.quote_identifier(&remote.name),
            if sort.asc { "ASC" } else { "DESC" },
            if sort.nulls_first { "FIRST" } else { "LAST" }
        ));
        indexes.push(*index);
    }
    if ordering.is_empty() {
        return None;
    }
    let order = ordering.join(", ");
    let filters =
        crate::dialect::translate_exact_filters(req.filters, &source.schema, &source.remote)?;
    let select = |range: Option<&SplitRange>| {
        let sql = build_select(
            &source.remote,
            Some(req.projection),
            &filters,
            range,
            None,
            &PostgresDialect,
        )
        .ok()?;
        Some(format!("{sql} ORDER BY {order}"))
    };
    let pk = source
        .primary_key
        .as_ref()
        .and_then(|name| source.remote.columns.iter().position(|c| c.name == *name));
    let mut bounds = KeyBounds::new();
    let mut restricted = false;
    if let Some(key) = pk {
        for predicate in req.filters {
            restricted |= bounds.constrain(predicate, key);
        }
    }
    let ranges = || {
        (0..source.split.partition_count())
            .map(|i| source.split.range(i))
            .filter(|r| bounds.intersects(r.as_ref()))
            .map(|r| select(r.as_ref()))
            .collect::<Option<Vec<_>>>()
    };
    let queries = if indexes.len() == 1 && Some(indexes[0]) == pk {
        if restricted && source.split.partition_count() > 1 {
            let mut queries = ranges()?;
            if !req.order_by[0].asc {
                queries.reverse();
            }
            Queries::OrderedRanges(queries)
        } else {
            Queries::PrimaryKey(select(None)?)
        }
    } else if req.partial {
        Queries::Partial(ranges()?)
    } else {
        Queries::Complete(select(None)?)
    };
    let kinds = req
        .projection
        .iter()
        .zip(req.output_schema)
        .map(|(i, c)| {
            let remote = source.remote.columns.get(*i)?;
            Some((
                c.name.clone(),
                Kind::for_column(&c.name, &remote.remote_type, &c.data_type).ok()?,
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Arc::new(TopNSource {
        state: source.state.clone(),
        table: format!("{}.{}", source.remote.schema, source.remote.name),
        schema: req.output_schema.to_vec(),
        kinds,
        queries,
        limit: req.limit,
    }))
}

#[async_trait]
impl DataSource for TopNSource {
    fn scan_name(&self) -> &'static str {
        match self.queries {
            Queries::PrimaryKey(_) => "RemotePrimaryKeyTopNExec",
            Queries::OrderedRanges(_) => "RemoteRangeTopNExec",
            Queries::Complete(_) => "RemoteTopNExec",
            Queries::Partial(_) => "RemotePartialTopNExec",
        }
    }
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }
    fn partition_count(&self) -> usize {
        match &self.queries {
            Queries::Partial(sql) => sql.len().max(1),
            _ => 1,
        }
    }
    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        if partition >= self.partition_count() {
            return Err(ExecutionError::InvalidOperation(
                "TopN partition out of range".into(),
            ));
        }
        let schema = column_info_to_arrow_schema(&self.schema);
        if self.limit == 0 {
            return Ok(arneb_common::stream::stream_from_batches(schema, vec![]));
        }
        let query = match &self.queries {
            Queries::PrimaryKey(sql) | Queries::Complete(sql) => Some(sql),
            Queries::Partial(sql) => sql.get(partition),
            Queries::OrderedRanges(sql) if sql.len() <= 1 => sql.first(),
            Queries::OrderedRanges(sql) => return Ok(self.read_ranges(sql.clone(), ctx.clone())),
        };
        let Some(query) = query else {
            return Ok(arneb_common::stream::stream_from_batches(schema, vec![]));
        };
        let sql = build_copy_sql(&format!("{query} LIMIT {}", self.limit));
        tracing::debug!(target: "arneb::rdbms", catalog = %self.state.name, table = %self.table,
            strategy = self.scan_name(), partition, %sql, "remote TopN");
        Ok(build_copy_stream(
            &self.state,
            &self.table,
            &self.schema,
            self.kinds.clone(),
            sql,
            ctx,
            None,
        ))
    }
}

impl TopNSource {
    fn read_ranges(&self, queries: Vec<String>, ctx: ScanContext) -> SendableRecordBatchStream {
        let schema = column_info_to_arrow_schema(&self.schema);
        let columns = self.schema.clone();
        let kinds = self.kinds.clone();
        let state = self.state.clone();
        let table = self.table.clone();
        let mut remaining = self.limit;
        let inner = async_stream::try_stream! {
            let fail = |e: String| ExecutionError::InvalidOperation(format!(
                "postgresql catalog '{}', table '{table}': {e}", state.name
            ));
            let object = state.pool.get().await.map_err(|e| fail(pool_error(&e)))?;
            let mut conn = Connection { object: Some(object), completed: false };
            let client = conn.object.as_mut().expect("connection acquired");
            let tx = client.build_transaction()
                .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
                .read_only(true)
                .start().await.map_err(|e| fail(pg_error(&e)))?;
            for query in queries {
                if remaining == 0 {
                    break;
                }
                let sql = build_copy_sql(&format!("{query} LIMIT {remaining}"));
                tracing::debug!(target: "arneb::rdbms", catalog = %state.name, %table,
                    strategy = "RemoteRangeTopNExec", %sql, "remote TopN");
                let copy = tx.copy_out(sql.as_str()).await.map_err(|e| fail(pg_error(&e)))?;
                let mut batches = build_copy_stream(
                    &state, &table, &columns, kinds.clone(), sql, &ctx, Some(copy)
                );
                while let Some(batch) = batches.next().await {
                    let batch = batch?;
                    remaining -= batch.num_rows();
                    yield batch;
                }
            }
            tx.commit().await.map_err(|e| fail(pg_error(&e)))?;
            conn.completed = true;
        };
        Box::pin(PostgresStream {
            schema,
            inner: inner.boxed(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_bounds_outside_bigint_are_empty() {
        for (op, value) in [(BinaryOp::Gt, i64::MAX), (BinaryOp::Lt, i64::MIN)] {
            let mut bounds = KeyBounds::new();
            let predicate = PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                }),
                op,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int64(value),
                    span: None,
                }),
                span: None,
            };
            assert!(bounds.constrain(&predicate, 0));
            assert!(!bounds.intersects(None));
        }
    }
}
