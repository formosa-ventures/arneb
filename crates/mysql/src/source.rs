//! Execution side: one scan partition = one remote `SELECT`, read over the
//! binary protocol (a server-side prepared statement) and decoded straight
//! into Arrow builders.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::MemoryConsumer;
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{
    column_info_to_arrow_schema, AggregatePushdown, DataSource, ScanContext, TopNPushdown,
};
use arneb_planner::remote_join::PushedJoin;
use arneb_rdbms::{
    build_aggregate_select, build_join_aggregate_select, build_join_select, build_select,
    translate_filters, RemoteJoin, RemoteTable, SplitPlan, TranslateOptions,
};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::stream::{BoxStream, Stream, StreamExt};
use mysql_async::prelude::Queryable;

use crate::catalog::CatalogState;
use crate::decode::{Kind, RowDecoder};
use crate::{mysql_error, MysqlDialect};

const DEFAULT_BATCH_SIZE: usize = 8192;

/// Creates [`MysqlDataSource`]s from the table properties the catalog
/// wrote at planning time.
#[derive(Debug, Clone)]
pub struct MysqlConnectorFactory {
    state: Arc<CatalogState>,
}

impl MysqlConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for MysqlConnectorFactory {
    fn name(&self) -> &str {
        "mysql"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err = |e: String| ConnectorError::ReadError(format!("mysql table '{table}': {e}"));
        let join = match PushedJoin::from_properties(properties) {
            Some(pushed) => Some(Arc::new(
                pushed
                    .and_then(|p| RemoteJoin::from_pushed(&p))
                    .map_err(err)?,
            )),
            None => None,
        };
        let (remote, split) = match &join {
            Some(join) => (join.table(), join.split().clone()),
            None => (
                RemoteTable::from_properties(properties).map_err(err)?,
                SplitPlan::from_properties(properties).map_err(err)?,
            ),
        };
        if schema.len() != remote.columns.len() {
            return Err(err(format!(
                "plan schema has {} columns, remote table has {}",
                schema.len(),
                remote.columns.len()
            )));
        }
        Ok(Arc::new(MysqlDataSource {
            state: self.state.clone(),
            schema: schema.to_vec(),
            remote,
            split,
            primary_key: properties
                .get(arneb_planner::topn::TOPN_KEY)
                .filter(|key| !key.is_empty())
                .cloned(),
            join,
        }))
    }
}

/// A MySQL table (or view) as a partitioned data source.
#[derive(Debug)]
pub struct MysqlDataSource {
    state: Arc<CatalogState>,
    schema: Vec<ColumnInfo>,
    remote: RemoteTable,
    split: SplitPlan,
    primary_key: Option<String>,
    /// Set when the scan is a join the planner pushed: `remote` is then the
    /// join's derived table ([`RemoteJoin::table`]).
    join: Option<Arc<RemoteJoin>>,
}

/// One partition's statement and output columns with their decoders.
pub(crate) struct PartitionPlan {
    pub(crate) sql: String,
    pub(crate) columns: Vec<ColumnInfo>,
    pub(crate) kinds: Vec<(String, Kind)>,
    pub(crate) translation: arneb_rdbms::Translation,
}

impl MysqlDataSource {
    /// The statement partition `partition` runs for `ctx`.
    pub(crate) fn plan_partition(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<PartitionPlan, String> {
        let all: Vec<usize>;
        let indices: &[usize] = match &ctx.projection {
            Some(p) => p,
            None => {
                all = (0..self.schema.len()).collect();
                &all
            }
        };
        let mut columns = Vec::with_capacity(indices.len());
        let mut kinds = Vec::with_capacity(indices.len());
        for &i in indices {
            let info = self
                .schema
                .get(i)
                .ok_or_else(|| format!("projection index {i} out of range"))?;
            let remote = &self.remote.columns[i];
            kinds.push((
                info.name.clone(),
                Kind::for_column(&info.name, &remote.remote_type, &info.data_type)?,
            ));
            columns.push(info.clone());
        }
        let translation = translate_filters(
            &ctx.filters,
            &self.schema,
            &self.remote,
            &MysqlDialect,
            TranslateOptions {
                dynamic_from: ctx.dynamic_filters_start,
                compaction_threshold: self.state.config.domain_compaction_threshold,
            },
        );
        let range = self.split.range(partition);
        let sql = match &self.join {
            Some(join) => build_join_select(
                join,
                Some(indices),
                &translation,
                range.as_ref(),
                ctx.limit,
                &MysqlDialect,
            )?,
            None => build_select(
                &self.remote,
                Some(indices),
                &translation,
                range.as_ref(),
                ctx.limit,
                &MysqlDialect,
            )?,
        };
        Ok(PartitionPlan {
            sql,
            columns,
            kinds,
            translation,
        })
    }
}

#[async_trait]
impl DataSource for MysqlDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn scan_name(&self) -> &'static str {
        if self.join.is_some() {
            "RemoteJoinScanExec"
        } else {
            "ScanExec"
        }
    }

    fn partition_count(&self) -> usize {
        self.split.partition_count()
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    fn pushdown_aggregate(&self, request: &AggregatePushdown<'_>) -> Option<Arc<dyn DataSource>> {
        if !self.state.config.aggregation_pushdown_enabled {
            return None;
        }
        let plan = crate::pushdown::plan_aggregate(
            &self.remote,
            &self.schema,
            request,
            &self.state.server,
        )?;
        let count = if request.partial {
            self.partition_count()
        } else {
            1
        };
        let statements = (0..count)
            .map(|partition| {
                let range = request
                    .partial
                    .then(|| self.split.range(partition))
                    .flatten();
                match &self.join {
                    Some(join) => build_join_aggregate_select(
                        join,
                        &plan.select,
                        &plan.group_by,
                        &plan.filters,
                        range.as_ref(),
                        &MysqlDialect,
                    ),
                    None => build_aggregate_select(
                        &self.remote,
                        &plan.select,
                        &plan.group_by,
                        &plan.filters,
                        range.as_ref(),
                        &MysqlDialect,
                    ),
                }
            })
            .collect();
        Some(Arc::new(StatementSource {
            state: self.state.clone(),
            table: self.table_name(),
            schema: request.output_schema.to_vec(),
            kinds: plan.kinds,
            statements,
            scan_name: "ScanExec",
            event: if request.partial {
                "remote partial aggregate"
            } else {
                "remote aggregate"
            },
        }))
    }

    fn pushdown_topn(&self, request: &TopNPushdown<'_>) -> Option<Arc<dyn DataSource>> {
        // TopN over a pushed join is not pushed (yet): its plan reads the
        // base table's primary key and builds a base-table SELECT.
        if !self.state.config.topn_pushdown_enabled || self.join.is_some() {
            return None;
        }
        let select = |filters: &arneb_rdbms::Translation, partition: Option<usize>| {
            let range = partition.and_then(|p| self.split.range(p));
            build_select(
                &self.remote,
                Some(request.projection),
                filters,
                range.as_ref(),
                None,
                &MysqlDialect,
            )
            .ok()
        };
        let (plan, kinds) = crate::pushdown::plan_topn(
            &self.remote,
            &self.schema,
            self.primary_key.as_deref(),
            self.partition_count(),
            request,
            select,
        )?;
        Some(Arc::new(StatementSource {
            state: self.state.clone(),
            table: self.table_name(),
            schema: request.output_schema.to_vec(),
            kinds,
            statements: plan.statements(),
            scan_name: plan.scan_name(),
            event: "remote TopN",
        }))
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let table = self.table_name();
        let context = format!("mysql catalog '{}', table '{table}'", self.state.name);
        let fail = |e: String| ExecutionError::InvalidOperation(format!("{context}: {e}"));
        if partition >= self.partition_count() {
            return Err(fail(format!(
                "partition {partition} out of range ({} partitions)",
                self.partition_count()
            )));
        }
        let plan = self.plan_partition(ctx, partition).map_err(fail)?;
        tracing::debug!(
            target: "arneb::rdbms",
            catalog = %self.state.name,
            table = %table,
            partition,
            pushed_join = self.join.is_some(),
            dynamic_pushed = plan.translation.dynamic_pushed,
            dynamic_compacted = plan.translation.dynamic_compacted,
            dynamic_skipped = plan.translation.dynamic_skipped,
            sql = %plan.sql,
            "remote query"
        );
        Ok(build_stream(&self.state, context, plan, ctx))
    }
}

impl MysqlDataSource {
    /// `schema.table`, or the joined tables (`nation⋈region`), for logs.
    fn table_name(&self) -> String {
        match &self.join {
            Some(join) => join.label().to_string(),
            None => format!("{}.{}", self.remote.schema, self.remote.name),
        }
    }
}

/// A pushed-down aggregate or TopN: one prepared statement per partition.
#[derive(Debug)]
struct StatementSource {
    state: Arc<CatalogState>,
    table: String,
    schema: Vec<ColumnInfo>,
    kinds: Vec<(String, Kind)>,
    statements: Vec<String>,
    scan_name: &'static str,
    /// The `arneb::rdbms` debug event naming each statement.
    event: &'static str,
}

#[async_trait]
impl DataSource for StatementSource {
    fn scan_name(&self) -> &'static str {
        self.scan_name
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.statements.len()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = format!(
            "mysql catalog '{}', table '{}'",
            self.state.name, self.table
        );
        let sql = self.statements.get(partition).ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "{context}: partition {partition} out of range ({} partitions)",
                self.statements.len()
            ))
        })?;
        tracing::debug!(
            target: "arneb::rdbms",
            catalog = %self.state.name,
            table = %self.table,
            partition,
            strategy = self.scan_name,
            sql = %sql,
            "{}",
            self.event
        );
        let plan = PartitionPlan {
            sql: sql.clone(),
            columns: self.schema.clone(),
            kinds: self.kinds.clone(),
            translation: Default::default(),
        };
        Ok(build_stream(&self.state, context, plan, ctx))
    }
}

fn build_stream(
    state: &Arc<CatalogState>,
    context: String,
    plan: PartitionPlan,
    ctx: &ScanContext,
) -> SendableRecordBatchStream {
    let schema = column_info_to_arrow_schema(&plan.columns);
    let batch_size = ctx.batch_size.unwrap_or(DEFAULT_BATCH_SIZE).max(1);
    let mut decoder = RowDecoder::new(
        schema.clone(),
        plan.kinds,
        batch_size.min(DEFAULT_BATCH_SIZE),
    );
    let mut reservation = MemoryConsumer::new("MysqlScan").register(ctx.memory_pool.clone());
    let state = state.clone();
    let sql = plan.sql;
    let error = move |e: String| -> ArnebError {
        ExecutionError::InvalidOperation(format!("{context}: {e}")).into()
    };
    let inner = async_stream::try_stream! {
        let mut conn = state.conn().await.map_err(&error)?;
        // A dropped stream drops the result and the connection: the pool
        // reads the rest of the result before it reuses the connection.
        let mut result = conn
            .exec_iter(sql.as_str(), ())
            .await
            .map_err(|e| error(mysql_error(&e)))?;
        while let Some(row) = result
            .next()
            .await
            .map_err(|e| error(mysql_error(&e)))?
        {
            decoder.push(row.unwrap()).map_err(&error)?;
            if decoder.rows() >= batch_size {
                let batch = decoder.take_batch().map_err(&error)?;
                // Track the decode buffer at the size of the batch just
                // produced (the builders refill to about that size).
                // Infallible, like the Parquet scan: a scan cannot spill.
                let bytes = arneb_common::memory_pool::batch_memory_size(&batch);
                let held = reservation.size();
                if bytes > held {
                    reservation.grow(bytes - held);
                } else {
                    reservation.shrink(held - bytes);
                }
                yield batch;
            }
        }
        drop(result);
        drop(conn);
        reservation.free();
        if decoder.rows() > 0 {
            yield decoder.take_batch().map_err(&error)?;
        }
    }
    .boxed();
    Box::pin(MysqlStream { schema, inner })
}

struct MysqlStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for MysqlStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for MysqlStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
