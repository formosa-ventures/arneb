# Phase 3 roadmap — production readiness + federation

**Date:** 2026-10-16
**Status:** Approved design; each work item becomes its own OpenSpec change.

**Progress (2026-10-18, v0.1.3):** P2 admission control (`admission-control`, #138)
and P3 security (`security-tls-auth`, #136) are done, with review follow-ups in
#149–#152. P1's code is done (scan accounting, #137 / #148); its SF30
validation tasks (tracked-vs-RSS ratio, q21 SF30 distributed, 3-run stability)
and the SF100 spill smoke remain. #126 traced to the seed's file layout and is
fixed by #135. M2–M4 not started.

**Progress (2026-10-20, v0.1.4):** M2 F1 + F2 landed in #158
(`rdbms-postgresql-connector`, archived). F4 is `cross-source-join`: a mixed
TPC-H layout (dimensions in PostgreSQL, facts in Hive), dynamic-filter pushdown
into PostgreSQL with `IN`-list compaction, and the mixed-layout correctness gate.

**Progress (2026-10-22, v0.1.5):** M2 is done: F4 landed in #167
(`cross-source-join`; mixed-layout gate 22/22 at SF10, standalone and
distributed). M3: P4 stage 1 landed in #171 (`fault-tolerance-fail-clean`;
stage 2, query-level retry, is `query-retry`). P5 landed in #172
(`observability-metrics`: `/metrics`, slow-query log, Grafana dashboard) and
#173 (`query-history`: bounded history, `system.runtime.queries`, and the
Web UI's query list reads the same history). P6 is
`kubernetes-deployment` (GHCR images, `charts/arneb`, kind acceptance). G3
is `file-based-access-control` (Trino-format rules file, read checks,
filtered listings).

**Plan after v0.1.5 (2026-10-23):** see "Path to production" at the end of
this document. It adds gaps the original milestones did not cover (G1–G6)
and sequences the remaining work into releases ending at v0.2.0.

## Intent

Phase 1–2.5 made Arneb a correct, fast single-node and distributed engine:
TPC-H 22/22 cell-identical to Trino, faster on all 22 at SF10 and SF30 cold,
at ~0.14× Trino's peak memory. Phase 3 turns that engine into something a team
can run, and returns to the project's stated purpose — federated queries.

Phase 3 is done when **both** of these scenarios actually run:

1. **Replace an internal Trino cluster.** A team of ~5–10 people points
   BI / ad-hoc tooling (Superset, Metabase, dbt) at Arneb. Concurrent and
   oversized queries do not take the process down, unauthenticated users
   cannot connect, a lost worker does not wedge the cluster, and operators
   can see what is happening.
2. **Lakehouse + OLTP federation.** One SQL statement joins Hive/Iceberg
   tables with PostgreSQL (and later MySQL) tables, correctly, with filters
   and projections pushed into the remote database.

## Structure

Four milestones, alternating between the two tracks so that every milestone
ends with a scenario that can be demonstrated.

| Milestone | Theme | Work items | Depends on |
|---|---|---|---|
| M1 | Safe to share with a team | P1 memory accounting + spill, P2 admission control, P3 security | — |
| M2 | Federation MVP | F1 RDBMS connector framework, F2 PostgreSQL connector, F4 cross-source join | M1/P3 |
| M3 | Survives failure, observable | P4 fault tolerance, P5 observability, P6 deployment | M1 |
| M4 | Wider federation | F3 MySQL connector, deeper pushdown | M2 |

M1 comes first because federation exposes operational databases: Arneb must
authenticate users and bound memory before it is pointed at one.

Every work item follows the project's validation tiers (`CLAUDE.md` →
"Performance validation workflow"): Tier 1 local `cargo`, Tier 2 local
distributed plumbing, Tier 3 remote SF30 for final numbers only. Runtime
knobs follow `docs/guide/configuration.md` — an `ARNEB_*` variable read,
applied and logged by the binary.

---

## M1 — Safe to share with a team

### P1 — Finish memory accounting and spill

Completes the open `exec-memory-accounting` change (14/23 tasks done at the time of writing).

- Bring Parquet scan decode buffers under `MemoryReservation`, after first
  verifying the produced `RecordBatch` is not double-counted downstream.
- Measure SF30 worker tracked-bytes vs RSS and record the converged ratio.
- Investigate and fix issue #126 (q18 SF10 peak memory 2.0–4.7 GB across
  identical runs).

**Acceptance**
- q21 SF30 completes in distributed mode on the constrained host.
- SF30 22/22 stable across 3 repeated runs: no OOM, no bistable outliers.
- SF1 trino-diff stays cell-identical (1e-9).

### P2 — Admission control

- Per-query memory limit (`query_max_memory`); exceeding it fails the query
  with a clear error instead of exhausting the host.
- Wire the existing `ResourceGroupManager` into dispatch: a concurrency cap
  with a queue for queries over the cap.
- Statement timeout: `SET statement_timeout` on pgwire,
  `query_max_execution_time` session property on the Trino protocol.
- Defaults, caps and timeouts are runtime knobs (`ARNEB_*`, logged at start).

**Acceptance**
- 20 concurrent SF10 queries: the process survives and queuing is observable.
- A query over its memory limit fails with a `53200`-class error.
- A timed-out query is cancelled and its memory and tasks are released.

### P3 — Security

- TLS on pgwire (`sslmode=require` / `verify-full`).
- HTTPS on the Trino listener with HTTP Basic auth against the shared
  `[auth]` user store (issue #85).
- Coordinator ↔ worker Flight RPC authenticated with a shared secret;
  TLS optional.

**Acceptance**
- `psql "sslmode=verify-full"` connects; `trino --password` works over https.
- A worker presenting a wrong secret is rejected at registration.
- With none of these configured, behavior is unchanged.

**Order:** P1 before P2 (the memory limit depends on accurate tracking).
P3 is independent and can run in parallel.

---

## M2 — Federation MVP

### F1 — RDBMS connector framework

A new crate (working name `crates/rdbms`) shared by all remote-SQL connectors.

- A `Dialect` trait owning type mapping, translation of pushed-down
  expressions into remote SQL, and identifier quoting. A new database is one
  dialect implementation.
- Pushdown: projection, filter (comparisons, `IN`, `IS NULL`, `LIKE`), limit.
  Untranslatable expressions stay in Arneb; they never fail the query.
- Connection pooling, and splits by numeric primary-key range so several
  workers read in parallel.
- Built on the existing `ConnectorFactory` + `DataSource` traits. If the
  pushdown interface is insufficient, the change's `design.md` states exactly
  what is extended and why.

### F2 — PostgreSQL connector

- `tokio-postgres`; configured as `[[catalogs]] type = "postgresql"`, with
  schema and table discovery.
- Read-only. Writes and DDL are out of scope.
- Types: everything TPC-H uses, plus `timestamp`, `timestamptz`, `uuid`,
  `text`, `numeric`. Unsupported types fail with a clear error.

F1 and F2 are designed together (a concrete dialect keeps the framework
honest) but land as two OpenSpec changes.

### F4 — Cross-source join and validation

- Add PostgreSQL to `docker-compose.yml`; give the bundled Trino a
  `postgresql` catalog over the same database.
- Mixed TPC-H layout: dimensions (`nation`, `region`, `customer`,
  `supplier`, `part`, `partsupp`) in PostgreSQL, facts (`orders`,
  `lineitem`) in Hive.
- Dynamic filters reach PostgreSQL: build-side keys pushed as `IN (...)` or
  a range predicate.

**Acceptance**
- Mixed-layout TPC-H 22/22 cell-identical to Trino on the same layout.
- PostgreSQL's query log shows filters and projections pushed down.
- Mixed-layout SF10 latency and memory reported next to Trino. No win
  threshold — M2 gates on correctness and pushdown behavior.

---

## M3 — Survives failure, observable

### P4 — Fault tolerance

- **Stage 1, fail cleanly.** When a worker dies mid-query, the coordinator
  detects it (heartbeat timeout and Flight stream errors) and fails the query
  with a clear error. Its tasks on the other workers are cancelled and their
  resources released — no zombie tasks. A worker that re-registers accepts new
  tasks normally.
- **Stage 2, query-level retry.** The equivalent of Trino's
  `retry_policy = QUERY`: a failed read-only query re-runs on the remaining
  workers. Off by default.
- Task-level retry (needs exchange spooling) is out of scope.

**Acceptance**
- Killing a worker during SF10 q09 fails the query within 30 s, or completes
  it with retry enabled; the next queries run normally.
- Covered by an automated Tier 2 (local distributed) test.

### P5 — Observability

- Prometheus `/metrics` on the Web UI port: query counts by state, latency
  histogram, memory pool usage, queue depth, worker liveness.
- Bounded query history, shown in the Web UI and exposed as
  `system.runtime.queries` over both pgwire and the Trino protocol.
- A slow-query log on its own `tracing` target, threshold via `ARNEB_*`.
- An example Grafana dashboard JSON.

**Acceptance**
- Metrics are scraped with correct values from the Tier 2 stack (the
  `CLAUDE.md` rule for new instrumentation).

### P6 — Deployment

- Multi-arch images pushed to GHCR on every release.
- Helm chart: coordinator and workers as separate workloads, config in a
  ConfigMap, `[auth]` and TLS material in Secrets.
- `docs/guide/kubernetes.md`.

**Acceptance**
- CI runs `helm install` on kind (1 coordinator + 2 workers) and passes a
  TPC-H SF1 smoke test.

**Order:** P4 stage 1 before P5 (worker liveness metrics reuse its
detection). P6 last, so the chart covers M1's TLS and auth settings.

---

## M4 — Wider federation

### F3 — MySQL connector

- `mysql_async`, implemented as a new F1 dialect: type mapping, backtick
  quoting, MySQL `LIKE` / collation semantics.
- Any change F3 forces on the F1 framework is recorded in its `design.md` —
  it signals that the F1 abstraction was cut in the wrong place.

**Acceptance**
- The mixed TPC-H layout with MySQL in place of PostgreSQL is 22/22
  cell-identical to Trino on the same layout.

**Status (2026-12-06):** done in `openspec/changes/mysql-connector`. No F1
change was needed; 22/22 at SF1 standalone, distributed, and on a
case-insensitive-collation copy (Tier 2). Its design.md records three points
of friction in the F1 seam (empty select list, collation carried in
`remote_type`, pushability per column rather than per operator).

### Deeper pushdown

All gated per dialect capability, falling back to Arneb-side evaluation.

- Aggregate pushdown: `GROUP BY` with `COUNT` / `SUM` / `MIN` / `MAX`;
  `AVG` decomposed into `SUM` + `COUNT`; partial aggregate remote and final
  aggregate in Arneb when a table is read as multiple splits. **Done for
  PostgreSQL single-table aggregates in v0.2.3 (#319)**; see
  `docs/connectors/postgresql.md#aggregate-pushdown` for the supported forms.
  v0.2.4 adds the per-catalog switch `aggregation_pushdown_enabled` (#344),
  `BOOL_AND` / `BOOL_OR` (#350) and a `GROUP BY` with no aggregates (#352).
- TopN pushdown: `ORDER BY ... LIMIT n`. **Done for PostgreSQL single-table
  TopN in v0.2.4 (#355)**, with the per-catalog switch
  `topn_pushdown_enabled`.
- Join pushdown when both sides are in the same PostgreSQL/MySQL catalog.
  **Done for PostgreSQL `INNER` and key-only `LEFT` joins
  (`openspec/changes/pg-join-pushdown`)**, with the per-catalog switch
  `join_pushdown_enabled`. **MySQL has aggregate and TopN pushdown
  (`openspec/changes/mysql-agg-topn-pushdown`) and the same join pushdown
  (`openspec/changes/mysql-join-pushdown`)**, behind the same three
  switches (join pushdown is off by default for MySQL).

**Acceptance**
- `EXPLAIN` shows what was pushed; the remote query log shows the SQL.
- Mixed-layout correctness unchanged.
- Latency change M2 → M4 for affected queries, labeled with its tier.

---

## Out of scope for Phase 3

Candidates for a later phase:

- Iceberg delete files and Iceberg writes
- Delta Lake
- Writes to RDBMS catalogs (`INSERT` into PostgreSQL)
- Task-level retry and exchange spooling
- Other connectors (ClickHouse, Elasticsearch, …)

## Already in flight

These open changes are not part of Phase 3's milestones. Each is finished
or parked on its own merit:

- `dist-adaptive-partition` (11/19 tasks)
- `selective-dim-first-gating` (proposal only, uncommitted)
- Issue #116 — return `orc-rust` to crates.io once it supports arrow 60

---

## Path to production (added 2026-10-23, after v0.1.5)

Remaining Phase 3 items at v0.1.5: P1's SF30 validation, P4 stage 2, P6, and
M4. Checking scenario 1 ("replace an internal Trino cluster") against the
current code turned up gaps that none of the milestones cover. Each becomes
its own OpenSpec change.

### Gaps

- **G1 — Concurrent exchange failures (#139).** Under ~20 concurrent SF10
  queries on a local cluster, about one query per run fails with an h2
  `BrokenPipe` / `ConnectionReset` on a worker-to-worker Flight stream.
  Scenario 1 is exactly this workload. It is fixed before P4 stage 2, so
  retry does not hide it.
- **G2 — `cancel_query` vs a held partitioned-buffer lock (#156, item 3).**
  A cancel that loses the `try_lock` race leaves the buffer unflagged, which
  weakens P2's "a timed-out query releases its memory and tasks". Lands with
  G1.
- **G3 — Authorization.** Arneb authenticates users but does not authorize
  them: any authenticated user can read every catalog, including federated
  PostgreSQL. Minimum: file-based rules on catalog and schema read access,
  modeled on Trino's file-based access control.
- **G4 — Worker graceful drain.** On SIGTERM, a worker stops accepting
  tasks, finishes the running ones (bounded by a timeout), and deregisters.
  Without it, every Helm rolling upgrade fails in-flight queries.
- **G5 — Version handshake.** Workers report their version at registration
  and the coordinator rejects an incompatible one. This is also the
  compatibility plan #156 item 1 (scheme-less peer addresses) waits on.
- **G6 — Scenario 1 acceptance with real clients.** A Tier 2 concurrency
  soak (20 concurrent queries × N rounds, zero failures) in CI, plus smoke
  tests from Superset, Metabase and dbt.

### Releases

| Release | Theme | Items | Validation |
|---|---|---|---|
| v0.1.6 (shipped 2026-10-25) | Concurrency reliability | G1, G2, G6 soak test (#177); G4 and G5 landed early (#178, #179) | Tier 1 + 2 |
| v0.1.7 (shipped 2026-10-26) | Deployable, safe to share | P6 (#182); G3 (#183) and P4 stage 2 (#184, off by default) landed early; G6 client smoke in CI (#185) and queryable `pg_catalog`, stage 2a (#188) | Tier 1 + 2 + kind |
| v0.1.8 (shipped 2026-10-30) | Correctness fixes (unplanned) | Wrong results from per-partition grace builds (#191) and right-preserved eager aggregation (#206); null-extended outer-join columns now nullable (#203); joins inside a parenthesized `FROM` (#202); no partial cross-fragment domain from copartitioned joins (#198); RustSec dependency bumps (#200, #210) | Tier 1 + CI cluster smoke + kind |
| v0.2.0 (shipped 2026-11-07) | Headless agent interface | H1–H6 (#215–#220): state store, API tokens and authentication on every route; agent query API; remote MCP; manage API, write privileges and audit log; runtime config; MCP OAuth. Access rules also checked on the connector-resolved name (#221). See `2026-10-30-headless-agent-interface-design.md` | Tier 1 + Tier 2 per change + CI cluster smoke + kind; the headless acceptance scenario has not been run yet |
| v0.2.1 | Correctness and coverage | TPC-DS 103/103 cell-identical to Trino at SF1 (#224); join, planner and cast fixes (#225/#235, #234, #240, #241, #243, #253, #257, #259); worker heartbeat on its own thread with a 5 s timeout (#242, #252, #254); the headless acceptance scenario on kind in CI (#255); RustSec and dependency bumps (#260, #267, #268, #269) | Tier 1 + CI cluster smoke + kind + headless acceptance on kind |
| v0.2.2 | Arrays and cluster failure handling | Arrays, `= ANY` / `<> ALL`, `ARRAY_AGG` and `UNNEST` (G6 2b-1 part 1, #275); `GROUPING` with several arguments (#288); `IN` subqueries in a not-false position (#287); TINYINT/SMALLINT coercion (#292); a failed task fails its query at once (#281); a worker that misses heartbeats is probed before its queries fail (#293); pgwire `CancelRequest` (#278); spilling stops before the disk fills (#280); partial aggregate fused into the join fragment (#282); row-group pruning checks prepared once per file (#295); RustSec bumps (#298, #303) | Tier 1 + CI cluster smoke + kind + headless acceptance on kind |
| v0.2.3 | BI clients, aggregate pushdown, single-file Parquet parallelism | SQLAlchemy reflection over pgwire (G6 2b-1 part 2, #276) and Metabase over pgwire (G6 2b-2, #277); PostgreSQL single-table aggregate pushdown (M4, #319); a registered Parquet file read as parallel splits with row-group pruning and row-level filters (#291, #296, #311); the root stage's heavy work runs on a worker (#306); Flight served on its own control runtime (#294); strict run-time casts, `TRY_CAST`, SMALLINT/TINYINT literals and `FROM (VALUES)` (#286); DISTINCT and percentile state reserved against the memory pool (#285, #310); Extended Query parameters bound in one pass (#284); the production checklist (#315) | Tier 1 + CI cluster smoke + kind + headless acceptance on kind; Metabase checked by hand |
| v0.2.4 | Planner and spill performance, deeper PostgreSQL pushdown | PostgreSQL TopN pushdown (M4, #355), an aggregate pushdown switch (#344), `BOOL_AND`/`BOOL_OR` (#350) and keys-only `GROUP BY` (#352) pushdown; planner: column statistics by position (#356, #392), a semi join below the inner joins it filters (#339), UNION ALL branches read in source fragments (#359), group-key filters below the aggregate (#354), a distributed ROLLUP pre-aggregated at its finest level (#362, closes #232), dimensions joined before a LEFT JOIN to returns (#388), a GROUP BY without aggregates split (#320); execution: the streaming hash-join probe by default (#299) with its profile event (#300, #348), column pruning through UNION ALL, DISTINCT and Window (#338), one spill encoder across partitions (#340), later rows of resident aggregate groups spilled (#341), aggregate state accounted at its real size (#308), a single-partition scan probe spread across cores (#361), a repeated scalar subquery run once (#349); correctness: a BIGINT `SUM` that overflows fails and a distributed `AVG(bigint)` sums as DOUBLE (#347), `count(NULL)` counts no rows (#323), data errors report their SQLSTATE and Trino code (#289), an operator's spawned tasks stop when its output is dropped (#337), a worker's drain ends once the coordinator stops answering (#334) | Tier 1 + CI cluster smoke + kind + headless acceptance on kind; SF30 for the perf items by teammates |
| after headless | Client gaps | G6 stage 2b, done: arrays (v0.2.2), `json_build_object`, SQLAlchemy column reflection over pgwire and a Metabase run (v0.2.3); `pg_catalog` follow-ups (#189) remain | Tier 1 + 2 |
| in parallel | Large-scale memory | P1 SF30 validation, `dist-adaptive-partition` SF30 sweep (q18 SF30 still OOMs) | Tier 3 |
| v0.2.x (later) | Production-ready | Headless acceptance scenario green (done in v0.2.1, #255), scenario 1 checklist green, BI client smoke (G6), `docs/guide/production-checklist.md` | — |

M4 follows the production-ready release.

**Status (2026-10-30, v0.1.8):** G1–G5, P4 stage 2 and P6 are done. G1's
root cause is still open in #139: no break has reproduced since the
instrumentation landed. G6 is partly done: the soak test, the client smoke
suite and the pg_catalog stage 2a are in, and stage 2b and Metabase remain.
v0.1.8 shipped only the correctness fixes above, so G6 stage 2b moves to
a later release. **Added 2026-10-30:** v0.2.0 also makes Arneb headless, so a
remote agent can do every operation (H1–H6), and that work goes first. Left
before v0.2.0: the headless interface, G6 stage 2b, the P1 SF30 validation (Tier 3),
the production checklist, and the follow-ups in #156, #181, #187, #189,
#199, #201 and #205.

**Status (2026-11-07, v0.2.0):** v0.2.0 ships the headless agent interface
(H1–H6) and the resolved-name access check (#221) ahead of the other items
it was planned with. The production-ready gates move to a later v0.2.x:
the headless acceptance scenario on a kind cluster, G6 stage 2b with the BI
client smoke, the P1 SF30 validation (Tier 3), and the production
checklist. The review follow-ups are in #226.

**Status (2026-11-20, v0.2.1):** v0.2.1 is a correctness and coverage
release: all 103 TPC-DS queries now run and match Trino at SF1 (#224), and
it carries the join, planner and cast fixes listed in the table. The first
production-ready gate is met: the headless acceptance scenario runs on a
kind cluster in CI on every PR that touches the server, RPC or
dependencies, and nightly (#255). Left for the production-ready v0.2.x: G6
stage 2b with the BI client smoke, the P1 SF30 validation (Tier 3), and the
production checklist (#258 goes on it).

**Status (2026-11-24, v0.2.2):** v0.2.2 ships the engine half of G6
stage 2b-1: arrays with PostgreSQL's syntax over pgwire, `ARRAY_AGG`,
`UNNEST` and `= ANY` over arrays and array parameters (#275). On the
cluster side, a failed task now fails its query at once (#281), and a
worker that misses heartbeats is probed before its queries fail (#293).
Left for the production-ready v0.2.x: SQLAlchemy reflection over pgwire
(#276) and the Metabase run (#277) to finish G6 stage 2b, the P1 SF30
validation (Tier 3), and the production checklist (#258 goes on it).

**Status (2026-11-24, with #276):** G6 stage 2b-1 is done: arrays,
`json_build_object`, correlated `SELECT`-list subqueries and SQLAlchemy
postgresql-dialect reflection run over pgwire with no `pg_catalog`
fallback, checked in the client smoke on the 1+2 cluster. The Metabase run
(stage 2b-2, #277) remains.

**Status (2026-11-24, with #277):** G6 stage 2b is done. Stage 2b-2: a fresh Metabase v0.64.8.3 syncs the 1+2 cluster over pgwire (8 tables, 61 columns, the same types as PostgreSQL 17) and answers the 25 query-builder questions, a native `{{variable}}` question and an x-ray with no `pg_catalog` fallback, checked by hand with `scripts/client-smoke/metabase/` (`docs/superpowers/specs/2026-11-21-g6-stage-2b2-metabase-design.md`). It works with pgJDBC's default settings: result columns honor the binary format pgJDBC asks for from a statement's 5th execution on. The remaining gaps are listed in `docs/guide/clients.md`. Left for the production-ready v0.2.x: the P1 SF30 validation (Tier 3) and the production checklist.

**Order:** G1 first, because it makes the soak test and retry results
unreliable. G4 and G5 before P6 ships, so the chart's rolling upgrade does
not fail queries. G3 before v0.2.0 is announced.

**Status (2026-11-27, production checklist):** the checklist is in
`docs/guide/production-checklist.md`. It covers scenario 1's requirements
and the agent interface. For each item it gives the setting, the default,
and a check that the setting took effect. It also lists the open issues that
limit a deployment: #139, #247 (which #258's growth most likely belongs to),
#248 and #283. Left for the production-ready v0.2.x: the P1 SF30 validation
(Tier 3), and walking the checklist on a real deployment.

**Status (2026-11-27, v0.2.3):** v0.2.3 finishes G6 stage 2b: SQLAlchemy
reflection (#276) and Metabase (#277) work over pgwire. It also ships the
first M4 item, PostgreSQL single-table aggregate pushdown (#319). A
registered Parquet file is now read as parallel splits with row-group
pruning and row-level filters (#291, #296, #311); the SF30 run for #311's
row-group splits is with the teammates. The production checklist is in
(#315). Left for the production-ready v0.2.x: the P1 SF30 validation
(Tier 3) and walking the checklist on a real deployment.

**Status (2026-12-02, v0.2.4):** v0.2.4 is a planner and spill
performance release. It also takes M4 further: PostgreSQL TopN pushdown
(#355), per-catalog switches for aggregate and TopN pushdown, and
`BOOL_AND` / `BOOL_OR` and keys-only `GROUP BY` pushdown. A BIGINT `SUM`
that overflows now fails with `22003` instead of wrapping (#347). The next
milestone, v0.3.x (CLI, agent layer, embedded engine), is planned in
`2026-12-01-v0.3-milestone-design.md` (#364, tracking issue #365). Left for
the production-ready v0.2.x is unchanged: the P1 SF30 validation (Tier 3)
and walking the checklist on a real deployment.

**Status (2026-12-04, v0.3.0):** v0.3.0 is the first release of the v0.3.x
milestone (`2026-12-01-v0.3-milestone-design.md`). The query pipeline is
its own crate, `arneb-engine`, that every entry point shares; the `arneb`
crate embeds it in a Rust program; `read_parquet`, `read_csv` and
`FROM 'path'` query files directly; the binary has subcommands; and
`CREATE TABLE`, CTAS, `INSERT`, `DELETE` and `DROP TABLE` run on in-memory
tables. Aggregates spill by default (#407). The Phase 3 items left above
are unchanged.

**Status (2026-12-14, v0.3.3):** v0.3.1 and v0.3.2 had no status
paragraph here. v0.3.1 finished the v0.3 files and CLI items (`read_json`,
`union_by_name`, `COPY ... TO`, `arneb sql`, `arneb mcp`). v0.3.2 finished
M4's MySQL connector (#460) with aggregate and TopN pushdown (#462), added
PostgreSQL join pushdown within one catalog (#461) and the Python package
(#468). v0.3.3 is mostly M1 work. A hash aggregate over several input
partitions now spills under a per-query memory cap instead of failing with
`53200` (#519), and resident groups fold in memory and spill their state only
when it can't grow (#507, closing #316 and #384). Three sites that held memory
outside the pool are now reserved: a shared hash-join build through its probe
(#511), an exchange's received batches (#515) and a hash aggregate's output
(#516); grouped `SUM`/`AVG` state is smaller (#514). M4 gains PostgreSQL TopN
on sort expressions (#483). M3 gains a Flight write retry on `ENOBUFS` (#493),
which turned out to be the cause of #139, now closed. Left for M1: joins and
sorts still fail under a per-query cap in some queries (#513), the rest of
#247, and the SF30 memory validation (Tier 3). The other Phase 3 items left
above are unchanged.

**Status (2026-12-15, v0.3.4):** v0.3.4 is mostly M1 work on #513. Under a
per-query memory cap, `SortExec` is an external sort and the shared Grace
hash join spills its build and joins an oversized partition in chunks
(#522); LEFT/RIGHT/FULL, residual and semi/anti-join builds spill too
(#524); `WindowExec` streams by partition and reserves what it holds (#523),
and spills a partition that does not fit (#528); an aggregate spill
partition that does not fit on reload is split, with a 256 KiB floor on its
bound (#525). Parquet scans wait for room instead of forcing their read
buffers past the cap (#538, `ARNEB_SCAN_BACKPRESSURE`). These are validated
at SF10 locally; #513 stays open for the SF30 caps. For M3, outbound Flight
connections run on their own runtime, the likely cause of #512's
`BrokenPipe` (#530); dynamic filters now publish whenever a scan waits for
them, so `ARNEB_BROADCAST_DF` is gone and `ARNEB_DISTRIBUTED_DF` is read
from the coordinator (#536); a deep `UNION ALL` no longer overflows the
stack (#537). #248 step 1, the `arneb-spool` crate, landed but is not used
yet (#527, #547). Left for M1: the SF30 validation under a cap (Tier 3),
the rest of #247 (decoded batches in flight, item 4) and `DISTINCT` spill.
The other Phase 3 items left above are unchanged.

**Status (2026-12-20, v0.3.5):** v0.3.5 is mostly v0.3.x work (C4, A5's
OpenAPI document, A4's first slice; see `2026-12-01-v0.3-milestone-design.md`).
For M1, two sources of minute-long runtime stalls under a per-query cap at
SF30 (#542) now yield: grace pass 2, which also loads build chunks of at
least 1 MiB instead of one ~1 000-row spilled batch (#548), and a spilling
multi-partition aggregate's merge (#554). `ARNEB_S3_IO_THREADS` moves S3 I/O
to a runtime of its own, off by default, as a switch for that case (#549,
#563); #542 stays open until SF30 confirms. `UNION`, `INTERSECT` and
`EXCEPT` compare rows by value instead of by a hash of their text and
stream (#562); their state is not reserved on the pool yet (#564), which
joins the rest of #247 in what is left. For M3, `ARNEB_FLIGHT_IO_THREADS=0`
turns off #530's Flight connection runtime for the q18 A/B in #557 (#558).
A join's dynamic filter resolves in its own task (#546), and local plans no
longer build on the fact table (#521, standalone and embedded only). Left
for M1: the SF30 validation under a cap (Tier 3), the rest of #247 and
`DISTINCT` spill. The other Phase 3 items left above are unchanged.

**Status (2026-12-26, v0.3.6):** M1's memory work is validated at SF30, and
#247, #512, #513, #542 and #564 are closed. Set-operation row sets (#568) and
batches waiting between operators (#575) are reserved on the pool, and the
distributed partial aggregate bounds its state (#580). q04, q11 and q78 peak
at 0.9–2.4 GB on 12 GiB workers instead of being OOM-killed, all 103 TPC-DS
queries finish and match Trino at SF30, and the queries #513 lists pass under
their caps. For M3, the q18 slowdown after #530 is answered by 1 MiB HTTP/2
frames between nodes (#613, #557 closed), and the Helm chart is published to
GHCR (#615). For M4, MySQL same-catalog join pushdown landed, off by default
(#587). Left for M1: `DISTINCT` and set-operation spill, the output of
`GROUP BY ROLLUP` on the pool (#603), and the SF100 spill smoke. Task-level
retry (#248) and walking the production checklist on a real deployment are
unchanged.

**Status (2026-12-26, on main after v0.3.6):** the two M1 spill items left above
are done: `DISTINCT` aggregates (#620) and `UNION`, `INTERSECT` and `EXCEPT`
(#621) spill, and a `ROLLUP` streams its output with at most 256 grouping sets
(#619, closing #603). A global `DISTINCT` next to other aggregates, or over
several columns, still has to fit in the pool. Left for M1: the SF100 spill
smoke. Iceberg delete files, listed as out of scope above, are read since #643.
Task-level retry (#248) and walking the production checklist on a real
deployment are unchanged.

**Status (2026-12-27, v0.3.7):** M1's spill items ship in this release. For M4,
a read-only ClickHouse connector (#662), Iceberg REST catalogs (#642) and
`INSERT` into their tables, off by default (#692; #640 has the plan), landed.
Left for M1: the SF100 spill smoke. Task-level retry (#248) and walking the
production checklist on a real deployment are unchanged.

**Status (2026-12-28, v0.3.8):** for M4, Iceberg REST catalogs take
`CREATE TABLE AS` (#694), which completes the first version of #640, and scans
skip whole manifests (#699, closing #639). Left for M1: the SF100 spill smoke.
Task-level retry (#248) and walking the production checklist on a real
deployment are unchanged.

**Status (2026-12-31, v0.3.9):** for M4, read-only connectors for Delta Lake
(#726, #739), SQL Server (#752) and Kafka (#754), and MariaDB, StarRocks and
Doris through the MySQL connector (#750). Iceberg REST catalogs take `INSERT`
into partitioned tables, `CREATE TABLE` and `DROP TABLE`, with the files written
by the workers (#719, #734, #738). Hive and Iceberg tables list their array,
map and struct columns (#751, #753). For M3, the coordinator looks for the
lost worker behind a lost reader before it gives up (#764); some of these
queries are still not run again. Left for M1: the SF100 spill smoke.
Task-level retry (#248) and walking the production checklist on a real
deployment are unchanged.

**Status (2027-01-01, v0.3.10):** for M4, read-only connectors for MongoDB
(#780) and for Elasticsearch and OpenSearch (#755, #793), Avro and Protobuf
messages in Kafka (#774, #790), and `INSERT` into the Iceberg tables of a Hive
Metastore (#769), which completes the writes planned in #640 but for the SF30
write benchmark. Registered Hive partitions are pruned before their files are
listed (#776, refs #638). For M3, the coordinator calls the workers of a query
that lost a reader, to find the one that is gone (#784). Left for M1: the SF100
spill smoke. Task-level retry (#248) and walking the production checklist on a
real deployment are unchanged.

**Status (2027-01-01, v0.3.11):** for M4, read-only connectors for Oracle (#810)
and for copy-on-write Hudi tables (#798, #808), TopN pushdown to ClickHouse
(#799), deletion vectors and default values of Iceberg v3 tables (#803, #807),
and a fix for inserts lost next to Trino in tables without locks (#815). Left
for M1: the SF100 spill smoke. Task-level retry (#248) and walking the
production checklist on a real deployment are unchanged.

**Spill check (2027-01-02):** the SF100 spill smoke is replaced by TPC-DS and
TPC-H at SF30 with at most 1 GiB per query on each node, because the benchmark
host cannot hold SF100. On v0.3.8 all 125 queries finish with the right
results. This closes the last memory item of M1.
