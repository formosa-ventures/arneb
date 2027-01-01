//! Aggregates and `ORDER BY ... LIMIT` computed by the server.
//!
//! What can be told from the request and the mapping is decided when the
//! query is planned. The rest is in the documents: a field with several
//! values, a string the index left out, a text older than its subfield, an integer a double cannot hold, too
//! many groups. The search asks for that as well, and when the answer shows
//! any of it, the operation runs in Arneb over the plain scan. So a pushed
//! query returns what Arneb would, or takes longer.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::memory_pool::{batch_memory_size, MemoryConsumer, MemoryPool};
use arneb_common::stream::SendableRecordBatchStream;
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
use arneb_execution::{
    column_info_to_arrow_schema, AggregatePushdown, CoalescePartitionsExec, DataSource,
    ExecutionContext, ExecutionPlan, ScanContext, TopNPushdown,
};
use arneb_planner::topn::{TOPN_KEY, TOPN_ORDERED_COLUMNS};
use arneb_planner::{LogicalPlan, PlanExpr, SortExpr};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use reqwest::Method;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::client::parse;
use crate::decode::{batch, flat, Hits, Page, Shards};
use crate::mapping::{Column, Kind, Read, Search};
use crate::query::{translate_exact, Exact};
use crate::source::{fields_and_source, stream, trace, ElasticsearchDataSource};

/// Groups in one answer. With more, Arneb groups: reading the next page
/// makes the server go through all documents again.
const MAX_GROUPS: usize = 10_000;
/// The default `index.max_result_window`.
const MAX_ROWS: usize = 10_000;
/// From here on a double skips integers.
const EXACT_DOUBLE: f64 = 9_007_199_254_740_992.0;
/// Why an answer with a `cut` is not used.
const NOT_INDEXED: &str = "a string is not in the index";
/// The parts of a sorted search's answer that are read.
const TOP_ANSWER: &str = "timed_out,_shards.failed,_shards.failures,aggregations.cut.doc_count,\
                          hits.hits._id,hits.hits.sort,hits.hits.fields,hits.hits._source";

/// One grouping key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Key {
    kind: Kind,
}

/// One aggregate, computed from the server's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    /// `COUNT(*)`: the documents of the group.
    Rows,
    /// `COUNT(field)`.
    Count,
    Sum,
    /// The sum of integers cast to doubles: what a distributed `AVG` asks for.
    DoubleSum,
    Avg,
    Min(Kind),
    Max(Kind),
}

/// A search that computes an aggregate.
#[derive(Debug)]
struct AggregateSearch {
    keys: Vec<Key>,
    calls: Vec<Call>,
    /// Fields that must hold one value per document.
    single: usize,
    body: Value,
}

/// The column `expr` stands for, if the index holds its values exactly.
fn column<'a>(expr: &PlanExpr, columns: &'a [Column]) -> Option<(&'a Column, &'a Search)> {
    let PlanExpr::Column { index, .. } = expr else {
        return None;
    };
    let column = columns.get(*index)?;
    Some((column, exact_values(column)?))
}

fn exact_values(column: &Column) -> Option<&Search> {
    let search = column.search.as_ref()?;
    let usable = !column.array
        && !matches!(column.read, Read::Constant(_))
        && !search.normalized
        && search.doc_values;
    usable.then_some(search)
}

/// The field to sort by for the order Arneb has, and the type it has in an
/// index of an alias that lacks it.
fn sort_field(column: &Column, opensearch: bool) -> Option<(&Search, &'static str)> {
    // A string the index left out would sort as NULL.
    let search = exact_values(column).filter(|search| search.ignore_above.is_none())?;
    let unmapped = match column.kind {
        Kind::Bool => "boolean",
        Kind::Byte | Kind::Short | Kind::Int | Kind::Long => "long",
        Kind::Keyword | Kind::Text => "keyword",
        Kind::Date => "date",
        // OpenSearch (seen on 2.19 and 3.4) can leave out some of the first
        // rows without an error, or never answer.
        Kind::DateNanos if !opensearch => "date_nanos",
        Kind::Double => "double",
        _ => return None,
    };
    Some((search, unmapped))
}

/// Tells the planner which columns a worker may have the server sort by.
pub(crate) fn write_topn_properties(
    columns: &[Column],
    opensearch: bool,
    properties: &mut HashMap<String, String>,
) {
    let sortable: Vec<String> = (0..columns.len())
        .filter(|&i| sort_field(&columns[i], opensearch).is_some())
        .map(|i| i.to_string())
        .collect();
    // No column is known to be a key.
    properties.insert(TOPN_KEY.into(), String::new());
    properties.insert(TOPN_ORDERED_COLUMNS.into(), sortable.join(","));
}

/// Fields to check, each once.
#[derive(Default)]
struct Checks<'a> {
    single: Vec<&'a str>,
    /// Texts searched through a subfield that can lack their value: `(text,
    /// subfield)`. The value is longer than `ignore_above`, or the document
    /// is older than the subfield.
    texts: Vec<(&'a str, &'a str)>,
    /// Other fields whose long strings are not in the index.
    cut: Vec<&'a str>,
}

impl<'a> Checks<'a> {
    fn single(&mut self, search: &'a Search) {
        if !self.single.contains(&search.field.as_str()) {
            self.single.push(&search.field);
        }
    }

    /// Has the search find documents whose value the index left out. `None`
    /// if the server cannot tell.
    fn whole(&mut self, column: &'a Column, search: &'a Search, opensearch: bool) -> Option<()> {
        self.single(search);
        if column.kind == Kind::Text {
            self.text(column, search);
        } else if search.ignore_above.is_some() {
            // Only Elasticsearch lists such fields, in `_ignored`.
            if opensearch {
                return None;
            }
            if !self.cut.contains(&search.field.as_str()) {
                self.cut.push(&search.field);
            }
        }
        Some(())
    }

    fn text(&mut self, column: &'a Column, search: &'a Search) {
        let pair = (column.path.as_str(), search.field.as_str());
        if column.kind == Kind::Text && !self.texts.contains(&pair) {
            self.texts.push(pair);
        }
    }

    /// The columns a query searches. It matches every text without its
    /// subfield, so that they are seen here.
    fn searched(&mut self, query: &Exact, columns: &'a [Column]) -> Option<()> {
        for &index in &query.columns {
            let column = columns.get(index)?;
            if column.kind != Kind::Id {
                let search = column.search.as_ref().filter(|s| s.doc_values)?;
                self.single(search);
                self.text(column, search);
            }
        }
        Some(())
    }

    /// Adds the checks to a search's aggregations. A field holds one value in
    /// each document when it has as many values as documents that have it.
    fn render(&self, aggs: &mut Map<String, Value>) {
        for (i, field) in self.single.iter().enumerate() {
            aggs.insert(
                format!("values{i}"),
                json!({"value_count": {"field": field}}),
            );
            aggs.insert(
                format!("docs{i}"),
                json!({"filter": {"exists": {"field": field}}}),
            );
        }
        if let Some(cut) = self.not_indexed() {
            aggs.insert("cut".into(), cut);
        }
    }

    /// Counts the documents whose value the index lacks.
    fn not_indexed(&self) -> Option<Value> {
        let mut each: Vec<Value> = self
            .texts
            .iter()
            .map(|(text, subfield)| {
                json!({"bool": {
                    "filter": [{"exists": {"field": text}}],
                    "must_not": [{"exists": {"field": subfield}}],
                }})
            })
            .collect();
        if !self.cut.is_empty() {
            each.push(json!({"terms": {"_ignored": self.cut}}));
        }
        (!each.is_empty())
            .then(|| json!({"filter": {"bool": {"should": each, "minimum_should_match": 1}}}))
    }
}

/// The unit of a `date_trunc` as a calendar interval. Both count weeks from
/// Monday and, without a time zone, days in UTC.
fn calendar_interval(unit: &PlanExpr) -> Option<&'static str> {
    let PlanExpr::Literal {
        value: ScalarValue::Utf8(unit),
        ..
    } = unit
    else {
        return None;
    };
    ["minute", "hour", "day", "week", "month", "quarter", "year"]
        .into_iter()
        .find(|known| unit.eq_ignore_ascii_case(known))
}

fn plan_aggregate(
    columns: &[Column],
    request: &AggregatePushdown<'_>,
    max_list: usize,
    opensearch: bool,
) -> Option<AggregateSearch> {
    if (request.group_by.is_empty() && request.aggregates.is_empty())
        || request.output_schema.len() != request.group_by.len() + request.aggregates.len()
    {
        return None;
    }
    let query = translate_exact(request.filters, columns, max_list)?;
    let mut checks = Checks::default();
    checks.searched(&query, columns)?;

    let (key_schema, call_schema) = request.output_schema.split_at(request.group_by.len());
    let mut keys = Vec::new();
    let mut sources = Vec::new();
    for (i, (expr, output)) in request.group_by.iter().zip(key_schema).enumerate() {
        let (expr, unit) = match expr {
            PlanExpr::Function {
                name,
                args,
                distinct: false,
                ..
            } if name.eq_ignore_ascii_case("date_trunc") => match args.as_slice() {
                [unit, expr] => (expr, Some(calendar_interval(unit)?)),
                _ => return None,
            },
            expr => (expr, None),
        };
        let (column, search) = column(expr, columns)?;
        // The server groups `date_nanos` by milliseconds, and keeps `-0.0`
        // apart from `0.0`.
        let groups = match column.kind {
            Kind::Date => true,
            Kind::Bool
            | Kind::Byte
            | Kind::Short
            | Kind::Int
            | Kind::Long
            | Kind::Keyword
            | Kind::Text
            | Kind::Ip => unit.is_none(),
            _ => false,
        };
        if !groups || column.info().data_type != output.data_type {
            return None;
        }
        checks.whole(column, search, opensearch)?;
        let mut source = json!({"field": search.field, "missing_bucket": true});
        let kind = match unit {
            Some(unit) => {
                source["calendar_interval"] = unit.into();
                "date_histogram"
            }
            None => "terms",
        };
        sources.push(json!({ format!("k{i}"): { kind: source } }));
        keys.push(Key { kind: column.kind });
    }

    let mut calls = Vec::new();
    let mut metrics = Map::new();
    for (i, (expr, output)) in request.aggregates.iter().zip(call_schema).enumerate() {
        let PlanExpr::Function {
            name,
            args,
            distinct: false,
            order_by: None,
            ..
        } = expr
        else {
            return None;
        };
        let name = name.to_ascii_uppercase();
        let arg = match args.as_slice() {
            [] | [PlanExpr::Wildcard] if name == "COUNT" => None,
            [PlanExpr::Literal { value, .. }] if name == "COUNT" && *value != ScalarValue::Null => {
                None
            }
            [arg] => Some(arg),
            _ => return None,
        };
        let Some(arg) = arg else {
            if output.data_type != DataType::Int64 {
                return None;
            }
            calls.push(Call::Rows);
            continue;
        };
        // An integer argument can be widened first, which changes no result.
        let (arg, cast) = match arg {
            PlanExpr::Cast {
                expr,
                data_type: to @ (DataType::Int64 | DataType::Float64),
                ..
            } if matches!(name.as_str(), "SUM" | "AVG") => (expr.as_ref(), Some(to)),
            arg => (arg, None),
        };
        let (column, search) = column(arg, columns)?;
        let integer = matches!(
            column.kind,
            Kind::Byte | Kind::Short | Kind::Int | Kind::Long
        );
        // Sums of doubles depend on the order they are added in.
        let ordered = integer || matches!(column.kind, Kind::Double | Kind::Date);
        let same_type = column.info().data_type == output.data_type;
        let call = match (name.as_str(), &output.data_type) {
            ("COUNT", DataType::Int64) => Call::Count,
            ("SUM", DataType::Int64) if integer => Call::Sum,
            ("SUM", DataType::Float64) if integer && cast == Some(&DataType::Float64) => {
                Call::DoubleSum
            }
            ("AVG", DataType::Float64) if integer && !request.partial => Call::Avg,
            ("MIN", _) if ordered && same_type => Call::Min(column.kind),
            ("MAX", _) if ordered && same_type => Call::Max(column.kind),
            _ => return None,
        };
        checks.whole(column, search, opensearch)?;
        let metric = match call {
            Call::Count => "value_count",
            _ => "stats",
        };
        metrics.insert(format!("a{i}"), json!({ metric: {"field": search.field} }));
        calls.push(call);
    }

    let mut aggs = Map::new();
    if keys.is_empty() {
        aggs.append(&mut metrics);
    } else {
        let mut groups = json!({"composite": {"size": MAX_GROUPS, "sources": sources}});
        if !metrics.is_empty() {
            groups["aggs"] = metrics.into();
        }
        aggs.insert("groups".into(), groups);
    }
    checks.render(&mut aggs);
    let mut body = json!({"size": 0, "track_total_hits": true});
    if !aggs.is_empty() {
        body["aggs"] = aggs.into();
    }
    if let Some(query) = query.query {
        body["query"] = query;
    }
    Some(AggregateSearch {
        keys,
        calls,
        single: checks.single.len(),
        body,
    })
}

/// Why an answer is not used.
#[derive(Debug, PartialEq)]
enum Refused {
    /// Arneb can still compute it.
    Local(&'static str),
    Failed(String),
}

impl From<String> for Refused {
    fn from(e: String) -> Self {
        Refused::Failed(e)
    }
}

impl AggregateSearch {
    /// The answer as rows of `schema`.
    fn read(&self, bytes: &[u8], schema: &SchemaRef) -> Result<RecordBatch, Refused> {
        #[derive(Deserialize)]
        struct Answer {
            #[serde(default)]
            timed_out: bool,
            #[serde(rename = "_shards")]
            shards: Shards,
            hits: Hits,
            #[serde(default)]
            aggregations: Map<String, Value>,
        }
        let answer: Answer = parse(bytes)?;
        // The plain scan names the reason if it meets the same.
        if answer.timed_out || answer.shards.check().is_err() {
            return Err(Refused::Local("some shards did not answer"));
        }
        let aggs = &answer.aggregations;
        let number = |name: &str, field: &str| {
            aggs.get(name)
                .and_then(|a| a.get(field)?.as_u64())
                .ok_or_else(|| Refused::Failed(format!("the answer lacks '{name}'")))
        };
        for i in 0..self.single {
            if number(&format!("values{i}"), "value")? != number(&format!("docs{i}"), "doc_count")?
            {
                return Err(Refused::Local("a field holds several values"));
            }
        }
        if aggs.contains_key("cut") && number("cut", "doc_count")? > 0 {
            return Err(Refused::Local(NOT_INDEXED));
        }

        let mut columns = vec![Vec::new(); self.keys.len() + self.calls.len()];
        if self.keys.is_empty() {
            self.metrics(answer.hits.total.value, aggs, &mut columns)?;
        } else {
            let buckets = aggs
                .get("groups")
                .and_then(|groups| groups.get("buckets")?.as_array())
                .ok_or_else(|| Refused::Failed("the answer has no groups".into()))?;
            if buckets.len() >= MAX_GROUPS {
                return Err(Refused::Local("too many groups"));
            }
            for bucket in buckets {
                let bucket = bucket
                    .as_object()
                    .ok_or_else(|| Refused::Failed("a group is not an object".into()))?;
                for (i, key) in self.keys.iter().enumerate() {
                    let value = bucket
                        .get("key")
                        .and_then(|k| k.get(format!("k{i}")))
                        .ok_or_else(|| Refused::Failed("a group lacks a key".into()))?;
                    columns[i].push(match value {
                        Value::Null => None,
                        value if key.kind == Kind::Date => Some(value.to_string().into()),
                        value => Some(value.clone()),
                    });
                }
                let rows = bucket
                    .get("doc_count")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| Refused::Failed("a group lacks its count".into()))?;
                self.metrics(rows, bucket, &mut columns[self.keys.len()..])?;
            }
        }
        let kinds = self
            .keys
            .iter()
            .map(|key| key.kind)
            .chain(self.calls.iter().map(|call| match call {
                Call::Rows | Call::Count | Call::Sum => Kind::Long,
                Call::DoubleSum | Call::Avg => Kind::Double,
                Call::Min(kind) | Call::Max(kind) => *kind,
            }));
        let arrays = kinds
            .zip(&columns)
            .map(|(kind, values)| {
                let values: Vec<Option<&Value>> = values.iter().map(Option::as_ref).collect();
                flat(kind, &values)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new(schema.clone(), arrays).map_err(|e| e.to_string())?)
    }

    /// Adds the aggregates of one group.
    fn metrics(
        &self,
        rows: u64,
        aggs: &Map<String, Value>,
        columns: &mut [Vec<Option<Value>>],
    ) -> Result<(), Refused> {
        for (i, (call, column)) in self.calls.iter().zip(columns).enumerate() {
            let read = |field: &str| aggs.get(&format!("a{i}")).and_then(|a| a.get(field));
            let lacks = || Refused::Failed(format!("the answer lacks 'a{i}'"));
            let value = match call {
                Call::Rows => Some(rows.into()),
                Call::Count => Some(read("value").cloned().ok_or_else(lacks)?),
                _ => {
                    let count = read("count").and_then(Value::as_u64).ok_or_else(lacks)?;
                    if count == 0 {
                        column.push(None);
                        continue;
                    }
                    let double = |field| read(field).and_then(Value::as_f64).ok_or_else(lacks);
                    let (min, max) = (double("min")?, double("max")?);
                    match call {
                        Call::Min(kind) => Some(bound(*kind, min)?),
                        Call::Max(kind) => Some(bound(*kind, max)?),
                        _ => {
                            // No partial sum can have been rounded.
                            if min.abs().max(max.abs()) * count as f64 >= EXACT_DOUBLE {
                                return Err(Refused::Local("a sum a double cannot hold"));
                            }
                            let sum = double("sum")?;
                            Some(match call {
                                Call::Avg => json!(sum / count as f64),
                                Call::DoubleSum => json!(sum),
                                _ => json!(sum as i64),
                            })
                        }
                    }
                }
            };
            column.push(value);
        }
        Ok(())
    }
}

/// A `MIN` or `MAX`, which the server answers as a double.
fn bound(kind: Kind, value: f64) -> Result<Value, Refused> {
    if kind == Kind::Double {
        return Ok(json!(value));
    }
    if value.abs() >= EXACT_DOUBLE {
        return Err(Refused::Local("an integer a double cannot hold"));
    }
    Ok(match kind {
        // Read as in a scan, which gets milliseconds as text.
        Kind::Date => (value as i64).to_string().into(),
        _ => json!(value as i64),
    })
}

/// A sort key whose missing values the servers replace with a number that a
/// document can hold as well.
#[derive(Debug)]
struct Tie {
    /// The position in `ORDER BY`.
    key: usize,
    field: String,
    unmapped: &'static str,
    /// Whether NULL sorts as the smallest value and not as the largest.
    low: bool,
    /// What NULL sorts as, one per type the field can have in an index.
    stand_ins: &'static [i64],
}

impl Tie {
    fn new(key: usize, field: &str, kind: Kind, unmapped: &'static str, low: bool) -> Option<Self> {
        let stand_ins: &[i64] = match (kind, low) {
            (Kind::Int | Kind::Long, true) => &[i64::MIN, i32::MIN as i64],
            (Kind::Int | Kind::Long, false) => &[i64::MAX, i32::MAX as i64],
            (Kind::Date, true) => &[i64::MIN],
            // Nothing before 1970 fits the type.
            (Kind::DateNanos, true) => &[0],
            (Kind::Date | Kind::DateNanos, false) => &[i64::MAX],
            _ => return None,
        };
        Some(Tie {
            key,
            field: field.into(),
            unmapped,
            low,
            stand_ins,
        })
    }

    fn holds(&self, key: Option<&Value>) -> bool {
        key.and_then(Value::as_i64)
            .is_some_and(|v| self.stand_ins.contains(&v))
    }

    /// Asks for the value in the index that is closest to NULL's.
    fn body(&self) -> Value {
        json!({
            "size": 1,
            "track_total_hits": false,
            "_source": false,
            "query": {"exists": {"field": self.field}},
            "sort": [{ &self.field: {
                "order": if self.low { "asc" } else { "desc" },
                "unmapped_type": self.unmapped,
            }}],
        })
    }
}

/// A search that returns the first rows of an order.
#[derive(Debug)]
struct TopSearch {
    /// The keys where a document can hold the value NULL sorts as.
    ties: Vec<Tie>,
    /// Base-table columns to return.
    projection: Vec<usize>,
    body: Value,
}

fn plan_topn(
    columns: &[Column],
    request: &TopNPushdown<'_>,
    max_list: usize,
    opensearch: bool,
) -> Option<TopSearch> {
    if request.order_by.is_empty()
        || request.output_schema.len() != request.projection.len()
        || !(1..=MAX_ROWS).contains(&request.limit)
    {
        return None;
    }
    let query = translate_exact(request.filters, columns, max_list)?;
    let mut checks = Checks::default();
    for &index in &query.columns {
        let column = columns.get(index)?;
        checks.text(column, column.search.as_ref()?);
    }
    let mut sort = Vec::new();
    let mut ties = Vec::new();
    for (i, key) in request.order_by.iter().enumerate() {
        let (column, _) = column(&key.expr, columns)?;
        let (search, unmapped) = sort_field(column, opensearch)?;
        checks.text(column, search);
        // `-0.0` sorts before `0.0`: only a later key would show it.
        if column.kind == Kind::Double && i + 1 < request.order_by.len() {
            return None;
        }
        let low = key.asc == key.nulls_first;
        ties.extend(Tie::new(i, &search.field, column.kind, unmapped, low));
        sort.push(json!({ &search.field: {
            "order": if key.asc { "asc" } else { "desc" },
            "missing": if key.nulls_first { "_first" } else { "_last" },
            "unmapped_type": unmapped,
        }}));
    }
    let returned: Vec<&Column> = request
        .projection
        .iter()
        .map(|&i| columns.get(i))
        .collect::<Option<_>>()?;
    let mut body = json!({"size": request.limit, "sort": sort, "track_total_hits": false});
    fields_and_source(&returned, &mut body);
    if let Some(cut) = checks.not_indexed() {
        body["aggs"] = json!({"cut": cut});
    }
    if let Some(query) = query.query {
        body["query"] = query;
    }
    Some(TopSearch {
        ties,
        projection: request.projection.to_vec(),
        body,
    })
}

/// The plain scan, for the operations that run in Arneb after all.
#[derive(Debug)]
struct PlainScan(ElasticsearchDataSource);

#[async_trait]
impl DataSource for PlainScan {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.0.schema()
    }

    fn partition_count(&self) -> usize {
        self.0.partition_count()
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        self.0.scan(ctx, partition).await
    }
}

#[derive(Debug)]
enum Operation {
    Aggregate(AggregateSearch),
    Top(TopSearch),
}

/// An aggregate or a sorted search. The first partition returns all of it.
#[derive(Debug)]
pub(crate) struct PushedSource {
    source: ElasticsearchDataSource,
    schema: Vec<ColumnInfo>,
    partitions: usize,
    operation: Operation,
    /// The same in Arneb, over a scan of [`PlainScan`].
    local: LogicalPlan,
}

/// The name of the table in [`PushedSource::local`].
const LOCAL_TABLE: &str = "scan";

/// The rows of `source` that pass the filters, planned without pushdown.
fn local_rows(source: &ElasticsearchDataSource, filters: &[PlanExpr]) -> LogicalPlan {
    let scan = LogicalPlan::TableScan {
        table: TableReference::table(LOCAL_TABLE),
        schema: source.schema(),
        alias: None,
        properties: HashMap::new(),
        dynamic_filters_consumed: Vec::new(),
    };
    filters
        .iter()
        .fold(scan, |input, filter| LogicalPlan::Filter {
            input: Box::new(input),
            predicate: filter.clone(),
        })
}

pub(crate) fn aggregate(
    source: &ElasticsearchDataSource,
    request: &AggregatePushdown<'_>,
) -> Option<PushedSource> {
    let state = source.state();
    if !state.config.aggregation_pushdown_enabled {
        return None;
    }
    let search = plan_aggregate(
        source.columns(),
        request,
        state.config.domain_compaction_threshold,
        state.opensearch,
    )?;
    Some(PushedSource {
        source: source.clone(),
        schema: request.output_schema.to_vec(),
        // A partial aggregate keeps the partitions of the scan.
        partitions: if request.partial {
            source.partition_count()
        } else {
            1
        },
        operation: Operation::Aggregate(search),
        local: LogicalPlan::Aggregate {
            input: Box::new(local_rows(source, request.filters)),
            group_by: request.group_by.to_vec(),
            aggr_exprs: request.aggregates.to_vec(),
            schema: request.output_schema.to_vec(),
        },
    })
}

pub(crate) fn topn(
    source: &ElasticsearchDataSource,
    request: &TopNPushdown<'_>,
) -> Option<PushedSource> {
    let state = source.state();
    if !state.config.topn_pushdown_enabled {
        return None;
    }
    let search = plan_topn(
        source.columns(),
        request,
        state.config.domain_compaction_threshold,
        state.opensearch,
    )?;
    let order_by: Vec<SortExpr> = request.order_by.to_vec();
    let exprs = request
        .projection
        .iter()
        .map(|&index| PlanExpr::Column {
            index,
            name: source.columns()[index].name.clone(),
            span: None,
        })
        .collect();
    Some(PushedSource {
        source: source.clone(),
        schema: request.output_schema.to_vec(),
        partitions: if request.partial {
            source.partition_count()
        } else {
            1
        },
        operation: Operation::Top(search),
        local: LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(local_rows(source, request.filters)),
                    order_by,
                }),
                limit: Some(request.limit),
                offset: None,
            }),
            exprs,
            schema: request.output_schema.to_vec(),
        },
    })
}

#[async_trait]
impl DataSource for PushedSource {
    fn scan_name(&self) -> &'static str {
        match self.operation {
            Operation::Aggregate(_) => "ScanExec",
            Operation::Top(_) => "RemoteTopNExec",
        }
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.partitions
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = self.source.context();
        if partition >= self.partitions {
            return Err(ExecutionError::InvalidOperation(format!(
                "{context}: partition {partition} out of range"
            )));
        }
        let schema = column_info_to_arrow_schema(&self.schema);
        if partition > 0 {
            let rows = match &self.operation {
                Operation::Aggregate(search) => search.of_no_rows(&schema),
                Operation::Top(_) => Ok(RecordBatch::new_empty(schema.clone())),
            };
            return Ok(stream(
                schema,
                context,
                futures::stream::iter([rows]).boxed(),
            ));
        }
        match self.search(&schema).await {
            Ok(batch) => {
                let mut reservation =
                    MemoryConsumer::new("ElasticsearchPushdown").register(ctx.memory_pool.clone());
                // One bounded answer, already here: nothing to wait for.
                reservation.grow(batch_memory_size(&batch));
                let rows: BoxStream<'static, _> = async_stream::stream! {
                    yield Ok(batch);
                    drop(reservation);
                }
                .boxed();
                Ok(stream(schema, context, rows))
            }
            Err(Refused::Local(reason)) => {
                tracing::debug!(
                    target: "arneb::elasticsearch",
                    catalog = %self.source.state().name,
                    table = %self.source.name(),
                    reason,
                    "computed in Arneb instead"
                );
                self.run_locally(ctx.memory_pool.clone()).await
            }
            Err(Refused::Failed(e)) => {
                Err(ExecutionError::InvalidOperation(format!("{context}: {e}")))
            }
        }
    }
}

impl AggregateSearch {
    /// What a partition without rows adds to a partial aggregate.
    fn of_no_rows(&self, schema: &SchemaRef) -> Result<RecordBatch, String> {
        if !self.keys.is_empty() {
            return Ok(RecordBatch::new_empty(schema.clone()));
        }
        let zero = Value::from(0);
        let arrays = self
            .calls
            .iter()
            .map(|call| match call {
                Call::Rows | Call::Count => flat(Kind::Long, &[Some(&zero)]),
                Call::Sum => flat(Kind::Long, &[None]),
                Call::DoubleSum | Call::Avg => flat(Kind::Double, &[None]),
                Call::Min(kind) | Call::Max(kind) => flat(*kind, &[None]),
            })
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(schema.clone(), arrays).map_err(|e| e.to_string())
    }
}

impl PushedSource {
    async fn search(&self, schema: &SchemaRef) -> Result<RecordBatch, Refused> {
        match &self.operation {
            Operation::Aggregate(search) => {
                let bytes = self.post("_search", &[], &search.body).await?;
                search.read(&bytes, schema)
            }
            Operation::Top(search) => {
                let page = self.top(&search.body).await?;
                let cut = page.aggregations.get("cut").map(|cut| &cut["doc_count"]);
                match cut.map(Value::as_u64) {
                    None if search.body.get("aggs").is_none() => {}
                    Some(Some(0)) => {}
                    Some(Some(_)) => return Err(Refused::Local(NOT_INDEXED)),
                    _ => return Err(Refused::Failed("the answer lacks 'cut'".into())),
                }
                let hits = page.hits.hits;
                for tie in &search.ties {
                    if hits.iter().any(|hit| tie.holds(hit.sort.get(tie.key))) {
                        self.no_value_sorts_as_null(tie).await?;
                    }
                }
                let columns: Vec<&Column> = search
                    .projection
                    .iter()
                    .map(|&i| &self.source.columns()[i])
                    .collect();
                Ok(batch(&hits, &columns, schema)?)
            }
        }
    }

    /// A server that refuses the search may still answer a plain scan.
    async fn post(
        &self,
        api: &str,
        query: &[(&str, &str)],
        body: &Value,
    ) -> Result<Vec<u8>, Refused> {
        let state = self.source.state();
        trace(state, self.source.name(), 0, api, Some(body));
        let path = [self.source.name(), api];
        let answer = state.client.send(Method::POST, &path, query, Some(body));
        answer.await.map_err(|e| match e.status {
            Some(status) => {
                tracing::debug!(status, error = %e.message, "a pushed search was refused");
                Refused::Local("the server refused the search")
            }
            None => Refused::Failed(e.message),
        })
    }

    async fn top(&self, body: &Value) -> Result<Page, Refused> {
        let query = [
            ("filter_path", TOP_ANSWER),
            ("allow_partial_search_results", "false"),
        ];
        let page: Page = parse(&self.post("_search", &query, body).await?)?;
        page.check_shards()?;
        Ok(page)
    }

    /// Checks that no document holds the value NULL was sorted as.
    async fn no_value_sorts_as_null(&self, tie: &Tie) -> Result<(), Refused> {
        let page = self.top(&tie.body()).await?;
        match page.hits.hits.iter().any(|hit| tie.holds(hit.sort.first())) {
            true => Err(Refused::Local("a value that sorts like NULL")),
            false => Ok(()),
        }
    }

    async fn run_locally(
        &self,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let mut context = ExecutionContext::new().with_memory_pool(pool.clone());
        context.register_data_source(LOCAL_TABLE, Arc::new(PlainScan(self.source.clone())));
        let plan = context.create_physical_plan(&self.local)?;
        let plan: Arc<dyn ExecutionPlan> = match plan.output_partitioning().partition_count() {
            0 | 1 => plan,
            _ => Arc::new(CoalescePartitionsExec::new(plan).with_memory_pool(pool)),
        };
        plan.execute(0).await
    }
}
