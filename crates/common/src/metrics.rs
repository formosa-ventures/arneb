//! Process-wide query and exchange metrics in the Prometheus text
//! exposition format.
//!
//! The query tracker reports lifecycle changes once, across all listeners.
//! Values that are cheap to read at scrape time (admission
//! queue, memory pool, workers) are not stored: the `/metrics` handler reads
//! them and hands them to [`render`] as [`Gauge`]s.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

/// How a query ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryOutcome {
    /// Returned its result.
    Finished,
    /// Returned an error.
    Failed,
    /// Cancelled before it ended: by the client, the Web UI, or the client
    /// going away.
    Cancelled,
}

impl QueryOutcome {
    const ALL: [QueryOutcome; 3] = [Self::Finished, Self::Failed, Self::Cancelled];

    /// Stable label shared by Prometheus and query profiles.
    pub fn label(self) -> &'static str {
        match self {
            Self::Finished => "finished",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Upper bounds (seconds) of the query-duration histogram buckets.
pub const DURATION_BUCKETS_SECS: [f64; 12] = [
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
];

struct Histogram {
    buckets: [AtomicU64; DURATION_BUCKETS_SECS.len()],
    count: AtomicU64,
    sum_micros: AtomicU64,
}

impl Histogram {
    const fn new() -> Self {
        Self {
            buckets: [const { AtomicU64::new(0) }; DURATION_BUCKETS_SECS.len()],
            count: AtomicU64::new(0),
            sum_micros: AtomicU64::new(0),
        }
    }

    fn observe(&self, elapsed: Duration) {
        let secs = elapsed.as_secs_f64();
        if let Some(i) = DURATION_BUCKETS_SECS.iter().position(|&b| secs <= b) {
            self.buckets[i].fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_micros
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }

    fn render(&self, out: &mut String, name: &str, labels: &str) {
        let separator = if labels.is_empty() { "" } else { "," };
        let mut cumulative = 0;

        for (bound, bucket) in DURATION_BUCKETS_SECS.iter().zip(&self.buckets) {
            cumulative += bucket.load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "{name}_bucket{{{labels}{separator}le=\"{bound}\"}} {cumulative}"
            );
        }

        let count = self.count.load(Ordering::Relaxed);
        let sum = self.sum_micros.load(Ordering::Relaxed) as f64 / 1e6;

        let _ = writeln!(
            out,
            "{name}_bucket{{{labels}{separator}le=\"+Inf\"}} {count}"
        );

        if labels.is_empty() {
            let _ = writeln!(out, "{name}_sum {sum}");
            let _ = writeln!(out, "{name}_count {count}");
        } else {
            let _ = writeln!(out, "{name}_sum{{{labels}}} {sum}");
            let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
        }
    }
}

#[derive(Default)]
struct QueryMetrics {
    rows: AtomicU64,
    running: AtomicI64,
    outcomes: [AtomicU64; 3],
    durations: [Histogram; 3],
}

static QUERY_METRICS: std::sync::LazyLock<QueryMetrics> =
    std::sync::LazyLock::new(QueryMetrics::default);

// Sources come from the tracker. Only these fixed labels may reach Prometheus.
const PROTOCOLS: [&str; 5] = ["pgwire", "flight_sql", "trino", "api", "other"];
static BY_PROTOCOL: std::sync::LazyLock<[QueryMetrics; PROTOCOLS.len()]> =
    std::sync::LazyLock::new(Default::default);

fn protocol_metrics(source: &str) -> (&'static str, &'static QueryMetrics) {
    let index = PROTOCOLS
        .iter()
        .position(|p: &&str| *p == source)
        .unwrap_or(PROTOCOLS.len() - 1);
    (PROTOCOLS[index], &BY_PROTOCOL[index])
}

impl QueryMetrics {
    fn observe(&self, end: QueryEnd<'_>) {
        if end.was_running {
            self.running.fetch_sub(1, Ordering::Relaxed);
        }

        self.outcomes[end.outcome.index()].fetch_add(1, Ordering::Relaxed);
        self.durations[end.outcome.index()].observe(end.elapsed);
    }
}

fn render_protocols(out: &mut String) {
    header(
        out,
        "arneb_protocol_queries_running",
        "Running queries by protocol.",
        "gauge",
    );

    for (protocol, m) in PROTOCOLS.into_iter().zip(BY_PROTOCOL.iter()) {
        let _ = writeln!(
            out,
            "arneb_protocol_queries_running{{protocol=\"{protocol}\"}} {}",
            m.running.load(Ordering::Relaxed).max(0)
        );
    }

    header(
        out,
        "arneb_protocol_queries_total",
        "Queries by protocol and outcome.",
        "counter",
    );

    for (protocol, m) in PROTOCOLS.into_iter().zip(BY_PROTOCOL.iter()) {
        for outcome in QueryOutcome::ALL {
            let _ = writeln!(
                out,
                "arneb_protocol_queries_total{{protocol=\"{protocol}\",outcome=\"{}\"}} {}",
                outcome.label(),
                m.outcomes[outcome.index()].load(Ordering::Relaxed)
            );
        }
    }

    header(
        out,
        "arneb_protocol_rows_total",
        "Rows recorded for finished queries by protocol.",
        "counter",
    );

    for (protocol, m) in PROTOCOLS.into_iter().zip(BY_PROTOCOL.iter()) {
        let _ = writeln!(
            out,
            "arneb_protocol_rows_total{{protocol=\"{protocol}\"}} {}",
            m.rows.load(Ordering::Relaxed)
        );
    }

    header(
        out,
        "arneb_protocol_query_duration_seconds",
        "Query wall time by protocol and outcome.",
        "histogram",
    );

    for (protocol, m) in PROTOCOLS.into_iter().zip(BY_PROTOCOL.iter()) {
        for outcome in QueryOutcome::ALL {
            let labels = format!("protocol=\"{protocol}\",outcome=\"{}\"", outcome.label());
            m.durations[outcome.index()].render(
                out,
                "arneb_protocol_query_duration_seconds",
                &labels,
            );
        }
    }
}

/// Flight SQL statement delivery, aggregated across client connections on this node.
#[derive(Default)]
pub struct FlightSqlMetrics {
    /// Statements waiting for DoGet.
    pub pending: AtomicU64,
    /// Claimed streams still being delivered.
    pub active: AtomicU64,
    /// Rows delivered in successfully finished reads.
    pub rows: AtomicU64,
    /// Encoded statement frames handed to readers, including the schema.
    pub bytes: AtomicU64,
    /// Reads cancelled by the client or server.
    pub cancelled: AtomicU64,
    /// Expired tickets and reads that reached their deadlines.
    pub timeouts: AtomicU64,
    first_batch: Histogram,
    phases: [Histogram; 6],
}

/// Fixed phases observed by the Flight SQL listener. Frame and poll phases
/// can be observed multiple times during a single read.
#[derive(Clone, Copy)]
pub enum FlightPhase {
    /// Time spent waiting for admission.
    Queue,
    /// Authorization, catalog lookup and planning.
    Plan,
    /// Execution startup, including scalar subqueries.
    Start,
    /// Time waiting for a batch from the engine.
    Fetch,
    /// Time encoding a schema or data frame.
    Encode,
    /// Time waiting for the consumer to request a frame.
    Demand,
}

/// Records a duration even if the operation fails or is cancelled.
#[must_use]
pub struct FlightTimer(FlightPhase, std::time::Instant);

impl FlightPhase {
    /// Start measuring this operation.
    pub fn timer(self) -> FlightTimer {
        FlightTimer(self, std::time::Instant::now())
    }
}

impl Drop for FlightTimer {
    fn drop(&mut self) {
        FLIGHT_SQL.phases[self.0 as usize].observe(self.1.elapsed());
    }
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

/// Process-wide Flight SQL counters.
pub static FLIGHT_SQL: std::sync::LazyLock<FlightSqlMetrics> =
    std::sync::LazyLock::new(FlightSqlMetrics::default);

impl FlightSqlMetrics {
    /// Observe the time from statement submission to the first data frame,
    /// including admission, planning and the wait for the reader.
    pub fn first_batch(&self, elapsed: Duration) {
        self.first_batch.observe(elapsed);
    }

    fn render(&self, out: &mut String) {
        for (name, help, kind, value) in [
            (
                "arneb_flight_sql_pending_tickets",
                "Unclaimed statement tickets.",
                "gauge",
                &self.pending,
            ),
            (
                "arneb_flight_sql_active_streams",
                "Claimed statement streams.",
                "gauge",
                &self.active,
            ),
            (
                "arneb_flight_sql_rows_total",
                "Rows in completed reads.",
                "counter",
                &self.rows,
            ),
            (
                "arneb_flight_sql_bytes_total",
                "Encoded statement bytes sent to readers.",
                "counter",
                &self.bytes,
            ),
            (
                "arneb_flight_sql_cancellations_total",
                "Cancelled reads.",
                "counter",
                &self.cancelled,
            ),
            (
                "arneb_flight_sql_timeouts_total",
                "Ticket, idle and statement timeouts.",
                "counter",
                &self.timeouts,
            ),
        ] {
            header(out, name, help, kind);
            let _ = writeln!(out, "{name} {}", value.load(Ordering::Relaxed));
        }

        let name = "arneb_flight_sql_first_batch_seconds";
        header(out, name, "Time to the first data frame.", "histogram");
        self.first_batch.render(out, name, "");

        let name = "arneb_flight_sql_phase_seconds";
        header(
            out,
            name,
            "Duration of individual Flight SQL operations.",
            "histogram",
        );

        for (phase, h) in ["queue", "plan", "start", "fetch", "encode", "demand"]
            .into_iter()
            .zip(&self.phases)
        {
            h.render(out, name, &format!("phase=\"{phase}\""));
        }
    }
}

/// Default slow-query threshold, in milliseconds.
pub const DEFAULT_SLOW_QUERY_THRESHOLD_MS: u64 = 10_000;

/// The slow-query threshold in milliseconds; `0` = log off.
static SLOW_QUERY_THRESHOLD_MS: AtomicU64 = AtomicU64::new(DEFAULT_SLOW_QUERY_THRESHOLD_MS);

/// Set the slow-query threshold; `None` turns the slow-query log off. The
/// server sets it once at startup from `[observability]
/// slow_query_threshold_ms`.
pub fn set_slow_query_threshold(threshold: Option<Duration>) {
    let ms = threshold.map_or(0, |d| d.as_millis().max(1) as u64);
    SLOW_QUERY_THRESHOLD_MS.store(ms, Ordering::Relaxed);
}

/// The slow-query threshold; `None` when the log is off.
pub fn slow_query_threshold() -> Option<Duration> {
    let ms = SLOW_QUERY_THRESHOLD_MS.load(Ordering::Relaxed);
    (ms > 0).then(|| Duration::from_millis(ms))
}

/// Longest SQL text the slow-query log records.
const SLOW_QUERY_SQL_CHARS: usize = 2000;

/// A query started executing (it was admitted).
pub fn query_started() {
    query_started_for("other");
}

/// Report entry into Running for a query tracker source.
pub fn query_started_for(source: &str) {
    QUERY_METRICS.running.fetch_add(1, Ordering::Relaxed);
    protocol_metrics(source)
        .1
        .running
        .fetch_add(1, Ordering::Relaxed);
}

/// How one query ended, for [`query_ended`].
#[derive(Debug, Clone, Copy)]
pub struct QueryEnd<'a> {
    /// Its outcome.
    pub outcome: QueryOutcome,
    /// Wall time since entering Running, or since submission if never started.
    pub elapsed: Duration,
    /// Whether [`query_started`] was reported for it.
    pub was_running: bool,
    /// Rows returned, when finished.
    pub rows: Option<u64>,
    /// The error, when failed.
    pub error: Option<&'a str>,
    /// Its SQL, for the slow-query log.
    pub sql: &'a str,
}

/// A query ended: count it by outcome and duration, and log it on
/// `arneb::slow_query` when it ran at least the slow-query threshold.
pub fn query_ended(end: QueryEnd<'_>) {
    query_ended_for("other", None, end);
}

/// Record the same terminal transition in the aggregate and protocol series.
/// Query IDs are used only for log correlation.
pub fn query_ended_for(source: &str, id: Option<crate::identifiers::QueryId>, end: QueryEnd<'_>) {
    let (protocol, metrics) = protocol_metrics(source);
    QUERY_METRICS.observe(end);
    metrics.observe(end);

    if let (QueryOutcome::Finished, Some(rows)) = (end.outcome, end.rows) {
        metrics.rows.fetch_add(rows, Ordering::Relaxed);
    }

    if slow_query_threshold().is_some_and(|t| end.elapsed >= t) {
        let sql: String = end.sql.chars().take(SLOW_QUERY_SQL_CHARS).collect();
        tracing::warn!(
            target: "arneb::slow_query",
            protocol,
            query_id = id.as_ref().map(tracing::field::display),
            duration_ms = end.elapsed.as_millis() as u64,
            outcome = end.outcome.label(),
            rows = end.rows,
            error = end.error,
            sql,
            "slow query"
        );
    }
}

/// Distributed queries re-run after a worker was lost (P4 stage 2).
static QUERY_RETRIES: AtomicU64 = AtomicU64::new(0);

/// A distributed query is about to re-run after one of its workers was
/// lost (`retry_policy = "query"`).
pub fn query_retried() {
    QUERY_RETRIES.fetch_add(1, Ordering::Relaxed);
}

/// pgwire `pg_catalog` statements the engine could not run, answered
/// with the fixed result instead (pg-catalog-tables).
static PG_CATALOG_FALLBACKS: AtomicU64 = AtomicU64::new(0);

/// A pgwire `pg_catalog` statement failed in the engine and was answered
/// with the fixed result.
pub fn pg_catalog_fallback() {
    PG_CATALOG_FALLBACKS.fetch_add(1, Ordering::Relaxed);
}

/// How many pgwire `pg_catalog` statements were answered with the fixed
/// result instead of running in the engine, since the process started.
pub fn pg_catalog_fallbacks() -> u64 {
    PG_CATALOG_FALLBACKS.load(Ordering::Relaxed)
}

struct ExchangeMetrics {
    breaks_resumed: AtomicU64,
    breaks_failed: AtomicU64,
    dropped_early: AtomicU64,
}

static EXCHANGE_METRICS: ExchangeMetrics = ExchangeMetrics {
    breaks_resumed: AtomicU64::new(0),
    breaks_failed: AtomicU64::new(0),
    dropped_early: AtomicU64::new(0),
};

/// A consumer's exchange stream broke mid-stream on a transport error;
/// `resumed` when it was reopened and read on (#139).
pub fn exchange_stream_broke(resumed: bool) {
    let m = &EXCHANGE_METRICS;
    let counter = if resumed {
        &m.breaks_resumed
    } else {
        &m.breaks_failed
    };
    counter.fetch_add(1, Ordering::Relaxed);
}

/// A producer's exchange response stream was dropped before its end.
pub fn exchange_stream_dropped_early() {
    EXCHANGE_METRICS
        .dropped_early
        .fetch_add(1, Ordering::Relaxed);
}

/// A value read at scrape time, rendered as a Prometheus gauge.
#[derive(Debug, Clone)]
pub struct Gauge {
    /// Metric name (`arneb_…`).
    pub name: &'static str,
    /// `# HELP` text.
    pub help: &'static str,
    /// `(labels, value)` samples; labels as `key="value"` pairs.
    pub samples: Vec<(Vec<(&'static str, String)>, f64)>,
}

impl Gauge {
    /// A gauge with one unlabelled sample.
    pub fn single(name: &'static str, help: &'static str, value: f64) -> Self {
        Self {
            name,
            help,
            samples: vec![(Vec::new(), value)],
        }
    }
}

fn label_set(labels: &[(&str, String)]) -> String {
    if labels.is_empty() {
        return String::new();
    }
    let inner: Vec<String> = labels
        .iter()
        .map(|(k, v)| {
            let v = v
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            format!("{k}=\"{v}\"")
        })
        .collect();
    format!("{{{}}}", inner.join(","))
}

fn header(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

/// The query metrics plus `gauges`, in the Prometheus text format (0.0.4).
pub fn render(gauges: &[Gauge]) -> String {
    let m = &QUERY_METRICS;
    let mut out = String::new();
    header(&mut out, "arneb_build_info", "Arneb build.", "gauge");
    let _ = writeln!(
        out,
        "arneb_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    header(
        &mut out,
        "arneb_queries_running",
        "Queries executing now.",
        "gauge",
    );
    let _ = writeln!(
        out,
        "arneb_queries_running {}",
        m.running.load(Ordering::Relaxed).max(0)
    );
    header(
        &mut out,
        "arneb_queries_total",
        "Queries that ended, by outcome.",
        "counter",
    );
    for o in QueryOutcome::ALL {
        let _ = writeln!(
            out,
            "arneb_queries_total{{outcome=\"{}\"}} {}",
            o.label(),
            m.outcomes[o.index()].load(Ordering::Relaxed)
        );
    }
    header(
        &mut out,
        "arneb_query_duration_seconds",
        "Query wall time, by outcome.",
        "histogram",
    );
    for o in QueryOutcome::ALL {
        m.durations[o.index()].render(
            &mut out,
            "arneb_query_duration_seconds",
            &format!("outcome=\"{}\"", o.label()),
        );
    }

    render_protocols(&mut out);

    header(
        &mut out,
        "arneb_query_retries_total",
        "Distributed queries re-run after one of their workers was lost.",
        "counter",
    );
    let _ = writeln!(
        out,
        "arneb_query_retries_total {}",
        QUERY_RETRIES.load(Ordering::Relaxed)
    );
    header(
        &mut out,
        "arneb_pg_catalog_fallbacks_total",
        "pgwire pg_catalog statements the engine could not run, answered with the fixed result.",
        "counter",
    );
    let _ = writeln!(
        out,
        "arneb_pg_catalog_fallbacks_total {}",
        PG_CATALOG_FALLBACKS.load(Ordering::Relaxed)
    );
    let x = &EXCHANGE_METRICS;
    header(
        &mut out,
        "arneb_exchange_stream_breaks_total",
        "Exchange streams this node read that broke on a transport error, by outcome.",
        "counter",
    );
    for (outcome, counter) in [("resumed", &x.breaks_resumed), ("failed", &x.breaks_failed)] {
        let _ = writeln!(
            out,
            "arneb_exchange_stream_breaks_total{{outcome=\"{outcome}\"}} {}",
            counter.load(Ordering::Relaxed)
        );
    }
    header(
        &mut out,
        "arneb_exchange_streams_dropped_total",
        "Exchange streams this node served that were dropped before their end.",
        "counter",
    );
    let _ = writeln!(
        out,
        "arneb_exchange_streams_dropped_total {}",
        x.dropped_early.load(Ordering::Relaxed)
    );
    FLIGHT_SQL.render(&mut out);
    for g in gauges {
        header(&mut out, g.name, g.help, "gauge");
        for (labels, value) in &g.samples {
            let _ = writeln!(out, "{}{} {value}", g.name, label_set(labels));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(text: &str, series: &str) -> f64 {
        text.lines()
            .find_map(|l| l.strip_prefix(series).and_then(|r| r.strip_prefix(' ')))
            .unwrap_or_else(|| panic!("{series} missing in\n{text}"))
            .parse()
            .unwrap()
    }

    // The registry is process-wide, so one test drives every path and
    // asserts deltas.
    #[test]
    fn observations_are_counted_by_outcome_and_rendered() {
        let before = render(&[]);
        let finished = r#"arneb_queries_total{outcome="finished"}"#;
        let failed = r#"arneb_queries_total{outcome="failed"}"#;
        let cancelled = r#"arneb_queries_total{outcome="cancelled"}"#;
        let fin_count = r#"arneb_query_duration_seconds_count{outcome="finished"}"#;
        let fin_inf = r#"arneb_query_duration_seconds_bucket{outcome="finished",le="+Inf"}"#;

        let end = |outcome, was_running| QueryEnd {
            outcome,
            elapsed: Duration::from_millis(3),
            was_running,
            rows: None,
            error: None,
            sql: "SELECT 1",
        };

        query_started_for("pgwire");
        let mid = render(&[]);
        assert!(sample(&mid, "arneb_queries_running") >= 1.0);

        let running = r#"arneb_protocol_queries_running{protocol="pgwire"}"#;

        assert_eq!(sample(&mid, running) - sample(&before, running), 1.0);

        let mut finished_pg = end(QueryOutcome::Finished, true);
        finished_pg.rows = Some(7);

        query_ended_for("pgwire", None, finished_pg);
        query_ended_for("flight_sql", None, end(QueryOutcome::Failed, false));
        query_started();
        query_ended(end(QueryOutcome::Cancelled, true));
        exchange_stream_broke(true);
        exchange_stream_broke(false);
        exchange_stream_dropped_early();
        query_retried();
        pg_catalog_fallback();

        let after = render(&[Gauge {
            name: "arneb_workers",
            help: "Workers, by state.",
            samples: vec![
                (vec![("state", "alive".to_string())], 2.0),
                (vec![("state", "dead".to_string())], 0.0),
            ],
        }]);
        for (series, delta) in [
            (running, 0.0),
            (r#"arneb_protocol_rows_total{protocol="pgwire"}"#, 7.0),
            (
                r#"arneb_protocol_queries_total{protocol="pgwire",outcome="finished"}"#,
                1.0,
            ),
            (
                r#"arneb_protocol_queries_total{protocol="other",outcome="cancelled"}"#,
                1.0,
            ),
            (
                r#"arneb_protocol_queries_total{protocol="flight_sql",outcome="failed"}"#,
                1.0,
            ),
            (
                r#"arneb_protocol_queries_running{protocol="flight_sql"}"#,
                0.0,
            ),
            (
                r#"arneb_protocol_query_duration_seconds_count{protocol="pgwire",outcome="finished"}"#,
                1.0,
            ),
            (
                r#"arneb_protocol_query_duration_seconds_bucket{protocol="flight_sql",outcome="failed",le="+Inf"}"#,
                1.0,
            ),
            (finished, 1.0),
            (failed, 1.0),
            (cancelled, 1.0),
            (fin_count, 1.0),
            (fin_inf, 1.0),
            (
                r#"arneb_exchange_stream_breaks_total{outcome="resumed"}"#,
                1.0,
            ),
            (
                r#"arneb_exchange_stream_breaks_total{outcome="failed"}"#,
                1.0,
            ),
            ("arneb_exchange_streams_dropped_total", 1.0),
            ("arneb_query_retries_total", 1.0),
            ("arneb_pg_catalog_fallbacks_total", 1.0),
        ] {
            assert_eq!(
                sample(&after, series) - sample(&before, series),
                delta,
                "{series}"
            );
        }
        assert!(after.contains("# TYPE arneb_query_duration_seconds histogram"));
        assert!(
            after.contains(r#"arneb_workers{state="alive"} 2"#),
            "{after}"
        );
        assert!(after.contains("arneb_build_info{version="));
    }

    #[test]
    fn protocol_labels_are_bounded() {
        for source in ["pgwire", "flight_sql", "trino", "api", "other"] {
            assert_eq!(protocol_metrics(source).0, source);
        }

        assert_eq!(protocol_metrics("client-supplied-id").0, "other");
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(
            label_set(&[("worker_id", "a\"b\\c".to_string())]),
            r#"{worker_id="a\"b\\c"}"#
        );
    }
}
