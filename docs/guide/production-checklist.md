# Production Checklist

Walk this list before a team relies on Arneb in place of an internal Trino
cluster: a few people pointing BI and ad-hoc tools (Superset, Metabase, dbt,
notebooks) at one cluster. The goal is that concurrent and oversized queries
do not take a node down, unauthenticated users cannot connect, a lost worker
does not wedge the cluster, and operators can see what is happening.

Arneb's defaults suit a laptop, not a shared cluster. Out of the box:

- No authentication: `[auth] type = "none"`.
- No TLS.
- Flight RPC trusts every peer.
- `/metrics` is open.
- MCP is on.
- The Trino listener is on.

The one safe default is `bind_address = "127.0.0.1"`, so a fresh install is
reachable only from its own host. Every section below that opens a port
also closes one of these gaps.

Each item names the setting to use and how to confirm it took effect. Most
settings log their effective value at startup on the `arneb::config` target,
so `RUST_LOG=info` plus a grep is usually the check.

## 1. Who can connect

- [ ] **Password authentication is on.**
  - Set `[auth] type = "password"` with `[[auth.users]]` entries.
  - Generate each `password_hash` with `arneb hash-password --iterations 100000` (the default of 4096 iterations is low).
  - Under `none`, any client connects as any user it names.
  - See [Authentication](/guide/configuration#authentication).
- [ ] **pgwire and the Trino listener use TLS.**
  - Set `[tls] cert_path` and `key_path`. pgwire then requires TLS (`pgwire = "required"`) and the Trino listener serves HTTPS only.
  - Password auth with the Trino listener on and no `[tls]` refuses to start. Turn the listener off with `--no-trino` or `ARNEB_TRINO_ENABLED=false` if you do not use it.
  - The certificate is read at startup, so rotating it needs a restart.
  - See [TLS](/guide/configuration#tls).
- [ ] **The Web port is behind a TLS-terminating proxy.**
  - The Web UI, the HTTP API and MCP share one plain-HTTP port (pgwire + 1000).
  - Under password auth that port binds to `127.0.0.1` unless `[web] bind_address` is set. Set it only when a proxy terminates TLS in front of it.
  - Under `none`, anyone who reaches this port can cancel any query, so do not expose it.
  - See [Web UI](/guide/configuration#web-ui) and [Security notes](/guide/http-api#security-notes).
- [ ] **Login attempts are rate-limited at the proxy.** Arneb has no lockout after failed logins.
- [ ] **`/metrics` is protected or kept internal.**
  - Set `[web] metrics_auth = true`, or make sure only Prometheus can reach the port.
  - `/metrics` serves worker ids and admission gauges, and `system_information` rules do not hide them.

**Check:**
- `psql "host=<coordinator> sslmode=disable"` is refused.
- A connection with a wrong password is refused.
- `curl https://<proxy>/api/v2/queries` without a session or token answers `401`.

## 2. What each user can read

- [ ] **Access rules are loaded.**
  - Point `[access_control] rules_file` (`ARNEB_ACCESS_CONTROL_RULES_FILE`) at a Trino-style rules file.
  - With no file, every authenticated user reads every table, including federated PostgreSQL catalogs.
  - Rules only mean something under password auth.
  - See [Access Control](/guide/access-control).
- [ ] **Every section you rely on is present.** A missing section (`catalogs`, `schemas`, `tables`, `queries`, `system_information`) allows everything it governs.
- [ ] **Allow rules match the stored name.** A read is checked against both the name as written and the name the connector resolved, so a rule must match the table's stored name too. See [How rules match](/guide/access-control#how-rules-match).
- [ ] **Admins are named.**
  - `admin_users` (`ARNEB_ADMIN_USERS`) grants the manage API.
  - Nothing grants it by default, and under `none` every manage call is refused.
- [ ] **Reading files is off, or limited to named users.**
  - `[files] enabled` (`ARNEB_FILES_ENABLED`) lets SQL read any file the server can, through its storage credentials, including the files behind tables the rules hide.
  - With access rules loaded, only the users in `[files] users` (`ARNEB_FILES_USERS`) may read files. List only users who may read everything the server's storage credentials reach.
  - `[files] writes` (`ARNEB_FILES_WRITES`) lets the same users write any file the server can with `COPY ... TO`, including its configuration and rules files. Leave it off unless those users may.
  - See [Reading Files](/sql/files#turning-it-on).
- [ ] **PostgreSQL catalogs use a least-privilege database role.** Arneb's rules cover the tables a user names, but a PostgreSQL view's underlying tables are governed only by the catalog's own role.

**Check:**
- A user without a rule for a schema gets a permission error on `SELECT`.
- That user does not see the schema in `SHOW SCHEMAS` or `information_schema`.

## 3. The cluster's own traffic

- [ ] **A cluster secret is set.**
  - Set `[cluster] secret` (`ARNEB_CLUSTER_SECRET`, at least 32 characters) to the same value on every node. Every Flight call then carries it as a bearer token.
  - Without it, any host that reaches a node's RPC port can run tasks and read exchange data.
  - A coordinator refuses to start without it when a catalog carries credentials.
  - The Helm chart generates one.
  - See [Securing the Cluster](/guide/distributed#securing-the-cluster).
- [ ] **Cluster TLS is on when nodes talk over an untrusted network.**
  - Set `[cluster.tls]`. Without it, the secret crosses the network in clear text.
  - Cluster TLS encrypts but does not authenticate peers; the secret does that.
  - On Kubernetes each pod needs a certificate with its pod IP as an IP SAN, because the chart does not yet give workers stable DNS names. See [Secrets](/guide/kubernetes#secrets).
- [ ] **PostgreSQL and MySQL catalogs verify the server.**
  - Set `ssl_mode = "verify-full"`, with `ssl_root_cert` if the database has its own CA. The default, `prefer`, encrypts when the server supports it but does not check who answers.
  - See [Encrypted connections](/connectors/postgresql#encrypted-connections).

**Check:** a worker started with a different secret is never registered. It logs an error naming `[cluster] secret`, and the coordinator logs the rejection.

## 4. Oversized and concurrent queries

#258 is the case this section guards against: on a worker with no memory
limit, a large join grew until the OS killed the process.

Since then:
- the partial aggregate runs inside the join's fragment (#282);
- spill is bounded (#280);
- a failed task fails its query at once (#281);
- pgwire cancel works (#278).

The limits below are what keep one query from taking a node with it.

- [ ] **Admission limits fit the team.**
  - Size `[admission] max_running_queries` (default 8) and `max_queued_queries` (default 256) to the workload.
  - `0` means unlimited, which is risky without the memory limits below.
  - See [Admission Control](/guide/configuration#admission-control).
- [ ] **A per-query memory limit is set.**
  - Set `[memory] query_max_memory_per_node` (`ARNEB_QUERY_MAX_MEMORY_BYTES`). It is unset by default.
  - A query over the limit fails with `53200` (`EXCEEDED_LOCAL_MEMORY_LIMIT`) and the others keep running.
  - The limit is per node, not cluster-wide. Start around 0.5-0.8 × the node's spill budget.
- [ ] **The memory pool is bounded.**
  - In containers the pool follows the cgroup limit × `cgroup_ratio` (default 0.5).
  - On bare hosts, set `[memory] spill_budget_bytes`; otherwise the pool is unbounded.
  - Confirm with the startup line `memory pool installed … spill_budget_source=…`. It should not say `unbounded`.
- [ ] **Spill has its own disk and a cap.**
  - Point `TMPDIR` at a volume sized for spill.
  - `ARNEB_SPILL_MIN_FREE_BYTES` (default 1 GiB) keeps spill from filling the disk.
  - `ARNEB_SPILL_MAX_BYTES` caps one node's spill and has no default limit.
- [ ] **A statement timeout is set.**
  - The server-wide `[admission] statement_timeout` is off by default.
  - Clients can still set their own: `SET statement_timeout` on pgwire, `query_max_execution_time` on Trino.
- [ ] **Container memory limits are set on every pod.** The chart's `resources` default is empty, which leaves the pool unbounded on Kubernetes too.

**Check:**
- Run a query that needs more than the per-query limit, such as a `COUNT(DISTINCT ...)` over the largest table. It should fail with `53200` while a concurrent small query succeeds.
- `arneb_memory_pool_limit_bytes` appears in `/metrics`.

## 5. A lost worker

- [ ] **At least two workers.** The chart deploys two, with a PodDisruptionBudget that allows one disruption.
- [ ] **Heartbeat settings are understood.**
  - Workers heartbeat every 2 s (`heartbeat_interval_secs`). One missing for 10 s (`heartbeat_timeout_secs`) is probed before its queries fail, so they fail about 15 s after its last heartbeat.
  - A failed task fails its query at once.
  - See [When a Worker Fails](/guide/distributed#when-a-worker-fails).
- [ ] **Query retry is a deliberate choice.**
  - `retry_policy = "query"` (`ARNEB_RETRY_POLICY`) reruns a failed read-only query up to `query_retry_attempts` times (default 4). It is off by default.
  - A retried query's results are collected in full on the coordinator before the first row reaches the client.
  - Task-level retry (#248) does not exist yet.
  - See [Query retry](/guide/distributed#query-retry).
- [ ] **Drain fits the grace period.**
  - On SIGTERM a worker drains for up to `drain_timeout_secs` (default 120).
  - Kubernetes' `terminationGracePeriodSeconds` must be longer. The chart uses drain + 30 s.
  - See [Stopping a Worker](/guide/distributed#stopping-a-worker).
- [ ] **The coordinator is a single point of failure, and the team knows it.**
  - There is one coordinator. It does not drain, so when it restarts the queries in flight fail.
  - Upgrading to a new release is a short full restart: workers must run the coordinator's version. Schedule upgrades when the cluster is quiet.
  - See [Restarts and upgrades](/guide/kubernetes#restarts-and-upgrades).

**Check:**
- Delete one worker pod during a query. The query fails within about 15 s (or succeeds under `retry_policy = "query"`), and the next query runs on the remaining worker.
- `arneb_worker_up` drops to `0` for that worker.

## 6. Seeing what happens

- [ ] **Prometheus scrapes the coordinator's `/metrics`.**
  - There is a Grafana dashboard in `docker/observability/grafana/dashboards/arneb.json`.
  - Workers have no HTTP listener, so their memory pools are not exported.
  - See [Observability](/guide/observability).
- [ ] **Alerts are set on the metrics that matter:**
  - `arneb_worker_up == 0`
  - `arneb_admission_queued` staying high
  - `arneb_queries_total{outcome="failed"}` rising
  - `arneb_exchange_stream_breaks_total{outcome="failed"}` above zero (see #139 below)
- [ ] **Logs are collected.**
  - The slow-query log (`arneb::slow_query`, threshold `ARNEB_SLOW_QUERY_THRESHOLD_MS`, default 10 s) logs each slow statement with its duration, outcome and SQL.
  - The `arneb::admission`, `arneb::cluster` and `arneb::exchange` targets log queueing, worker state and exchange breaks.
- [ ] **Query history is sized.** `query_history_size` (default 100) sets how many finished queries `system.runtime.queries` keeps.
- [ ] **The audit log persists.**
  - Under password auth, manage and token actions are written to `<state>.audit.jsonl`.
  - With no `[state] path` it is in memory only and lost on restart.
  - See [Audit Log](/guide/configuration#audit-log).

## 7. Deployment

- [ ] **Pin the image version.** Use `ghcr.io/formosa-ventures/arneb:<version>` (amd64 and arm64), not `latest`.
- [ ] **Upgrade notes are read.** For v0.3.11, see [Upgrading to v0.3.11](/guide/install#upgrading-to-v0-3-11); coming from an earlier release than v0.3.10, also the sections below it.
- [ ] **The configuration passes `arneb config check`.** Run `arneb config check --config <file> --role coordinator` (and `--role worker` for the worker config) before rolling out a change. It runs the checks a start runs, without starting anything.
- [ ] **Configuration secrets live in a Secret.** Put `[auth]` users and catalog credentials in `existingConfigSecret`, not in values files.
- [ ] **The coordinator's state is on a volume you keep.**
  - Under password auth, users, tokens, runtime catalogs, rules and admission overrides live in the state file (`[state] path`).
  - Use `coordinator.state.persistence.existingClaim`, because `helm uninstall` deletes a PVC the chart created.
  - See [Coordinator state](/guide/kubernetes#coordinator-state).
- [ ] **`helm upgrade` keeps the cluster secret.** The kind CI job checks that it does. With a secret you manage yourself, keep it in the Secret the chart reads.

## 8. Clients

- [ ] **Your tools are on the tested list.**
  - Every PR runs psycopg2, psycopg 3, trino-python-client, the SQLAlchemy Trino dialect (Superset's path), dbt-trino, the SQLAlchemy PostgreSQL dialect and dbt-postgres against a 1+2 cluster.
  - Metabase over pgwire was checked by hand, and CI replays its statements.
  - Superset itself, Metabase's Trino driver and Trino JDBC have not been run against Arneb.
  - See [Checked in CI](/guide/clients#checked-in-ci).
- [ ] **The known gaps are acceptable.**
  - The gaps are listed in [Known gaps](/guide/clients#known-gaps), for example ISO day of week, one-part intervals only, and Rust regular-expression syntax.
  - dbt models must be ephemeral. Arneb creates tables only in Iceberg REST catalogs, and it cannot rename them there.
- [ ] **Your tools work with your security settings.** CI runs the client checks on a cluster with no auth and no TLS. Connect each tool the team uses to a staging cluster with your `[auth]` and `[tls]` settings.

## 9. Agent interface

Skip this section if nobody uses the HTTP API or MCP.

- [ ] **MCP is off unless it is used.**
  - Set `[mcp] enabled = false`.
  - When it is used, keep `allowed_hosts` to the names clients use and `allowed_origins` unset unless a browser client needs it.
  - See [MCP](/guide/mcp#security).
- [ ] **Tokens expire.**
  - Create tokens with `expires_in_days`; without it a token never expires.
  - There is no automatic rotation, so reissue and revoke on a schedule.
  - Revoking a token does not close pgwire connections already open with it.
  - See [API tokens](/guide/http-api#api-tokens).
- [ ] **Agents run with guardrails.** Since v0.3.5 `[agent_api] read_only` refuses writes in every agent statement, and `max_scan_bytes` refuses a statement whose tables are estimated to be larger, before it runs. Since v0.3.7 an API token can be [read-only](/guide/http-api#read-only-tokens), which holds on every protocol, and `audit_statements` records what agents run. The server-wide settings do not cover pgwire and the Trino protocol. See [Agent guardrails](/guide/configuration#agent-guardrails).
- [ ] **Agent API limits fit the memory budget.** `[agent_api]` caps rows, page bytes and retained result bytes (64 MiB per statement, 256 MiB per user, 1 GiB total by default).
- [ ] **OAuth for MCP goes through a TLS ingress.** `[oauth] issuer` turns it on. It needs password auth and MCP, and works on `/mcp` only. See [OAuth for MCP](/guide/kubernetes#oauth-for-mcp).

The headless acceptance scenario has run on a kind cluster every night and on
relevant PRs since v0.2.1 (`.github/workflows/acceptance.yml`). It covers
password auth, the agent API, MCP with Keycloak OAuth, the manage API,
runtime config, a coordinator restart and a worker delete.

## 10. Known limitations

These are open issues, not configuration. Weigh them against the workload
before relying on the cluster.

- **A broken partitioned exchange stream fails its query.**
  - A broken broadcast stream is read again from the first missing row; a broken partitioned stream fails its query.
  - The breaks seen under concurrency (#139: about 20 concurrent SF10 queries on a local macOS cluster) came from a transient `ENOBUFS` on a Flight server's TCP write. Since v0.3.3 that write is retried for up to 5 s instead of failing the connection (#493), and #139 is closed.
  - A `BrokenPipe` seen at SF30 (#512) came from a worker's outbound Flight connection missing its h2 keep-alive while the execution runtime was busy. Since v0.3.4 those connections run on a runtime of their own (#530), and a stall of 5 s or more on the execution runtime is logged on `arneb::runtime`. It has not come back in 750 SF30 query runs since, and #512 is closed.
  - A break from any other error is still logged with its errno on `arneb::exchange`. Watch `arneb_exchange_stream_breaks_total`.
- **Some memory is outside the pool.**
  - TPC-DS q04, q11 and q78 used to get 12 GiB workers OOM-killed at SF30 while the pool counted 2-3 GB (#247). v0.3.3 to v0.3.6 reserved what was missing: a shared hash-join build (#511), the batches an exchange receives (#515), a hash aggregate's output (#516), a window function's input (#523), the rows a set operation keeps (#568) and the batches waiting between operators (#575). In a cold SF30 run during 0.3.6's development, before #575, the larger worker peaked at 1.8, 0.9 and 2.4 GB on those three queries, and all 103 TPC-DS queries finished and matched Trino.
  - A batch being processed by an operator chain is still not counted (see below).
  - Size container limits with headroom above the pool.
- **Set operations keep what fits and spill the rest.** `UNION` (without `ALL`), `INTERSECT` and `EXCEPT` keep the distinct rows they have seen. Those rows are reserved on the pool since v0.3.6 (#568). Since v0.3.7, when the pool is full, the rows that do not fit go to disk and are compared one hash partition at a time, instead of failing with `53200`. A partition may take up to 256 KiB, or one larger row, past the limit.
- **Aggregate spill is partial.** Aggregate spill is on by default; `ARNEB_AGG_SPILL=0` (or `false`, `off`, `no`, in any case, or an empty value) turns it off. An aggregate whose state fits in the pool never spills. Its limits:
  - Since v0.3.3 an aggregate over several input partitions, the usual case on a cluster, spills as well: its partials write the rows they can't admit to disk, and the merge falls back to rebuilding the state by key-hash partition (#519). Before, it failed with `53200` when the pool was full.
  - A partition being rebuilt can't spill further, so it may take memory past a refusal, up to 4× an even share of the spilled state and at least 256 KiB. Since v0.3.4 a partition that needs more is split by a new hash and rebuilt in parts, up to 3 levels deep, instead of failing the query (#525). This is the one place an aggregate can briefly go over a per-query limit.
  - Groups admitted before the spill starts keep folding in memory; when their state can no longer grow, a range of them writes its state to disk and is merged back after the input ends (#316, #384). A single group whose state outgrows the whole pool (a huge `ARRAY_AGG`, say) still fails with `53200`.
  - Since v0.3.7 `COUNT`/`SUM`/`AVG(DISTINCT x)` spill like other aggregates, with `GROUP BY` and without. Without `GROUP BY` this needs every aggregate in the `SELECT` to be a `DISTINCT` one, `MIN` or `MAX`, all over the same `x`; otherwise the distinct values of the one group must fit in the pool, or the query fails with `53200`.
  - Since v0.3.7 a hash table sized from an estimated number of groups starts at no more than about an eighth of the memory limit. Before, a wrong estimate could fail a small aggregate under a low limit.
- **Joins, sorts and windows under a per-query limit.** Since v0.3.4 they spill instead of failing with `53200` when `query_max_memory_per_node` is reached:
  - `ORDER BY` writes sorted runs to disk and merges them (#522). The opt-in `ARNEB_SORT_MODE=merge` still does not spill.
  - `ORDER BY ... LIMIT k` holds only about `2 * k` rows at a time, or `k` + 8,192 for a small `k`, not its whole input (since v0.3.7). When those rows do not fit, it goes on as the sort above and spills. With an `OFFSET`, or when a sort key is not selected, this holds for up to 100,000 rows, the skipped ones included; for more the whole input is sorted.
  - A hash join of any type, with or without a residual condition, partitions its build to disk, and a partition that does not fit back is joined in chunks (#522, #524). Semi and anti joins spill too, including the compact `<>` build (TPC-H q21) that used to fail on a cluster with a message that its input can't be read again (#524).
  - A window function computes one partition at a time, and a partition that does not fit is spilled and computed by streaming over it (#523, #528).
  - Parquet scans read fewer splits at once instead of counting their buffers past the limit (#538, `ARNEB_SCAN_BACKPRESSURE`).
  - The limit is a target, not a hard cap. Some reservations have a floor or are forced, so a query can go past it by a bounded amount: about one row group per scan running at once, a spilled aggregate partition's bound (above), a sort's first 1 MiB of buffered input (the same for `ORDER BY ... LIMIT`) and its merge buffers, and since v0.3.5 a grace join's pass-2 build chunk, up to 1 MiB per join stream, or one batch if a batch is larger (#548, `ARNEB_GRACE_CHUNK_FLOOR_BYTES`). A query whose single batch, or single aggregate group, does not fit still fails.
  - Decoded Arrow batches waiting in the channels between operators inside a node are counted, and under the limit their producers wait (since v0.3.6, #575, `ARNEB_CHANNEL_BACKPRESSURE`); each channel can hold one batch past it, which is not counted, so it never takes room from an operator that cannot spill. A batch being processed by an operator chain without a channel in between (scan → filter → probe, for example) is still not counted, so a process can hold somewhat more than the pool counts.
  - At SF30 on a coordinator and two workers, the queries that used to fail under a limit now pass and match Trino, in one cold run each: TPC-DS q23a and q23b at 2 GiB, 1 GiB and 512 MiB, q67 and TPC-H q18 at 1 GiB and 512 MiB, and TPC-DS q04 at 512 MiB (#513). The other queries have not been run under a limit at SF30.
  - Under a small limit at SF30, grace join pass 2 and a spilling aggregate's merge used to hold an execution thread for up to minutes, long enough for an S3 read on that thread to fail the query (#542). Since v0.3.5 both give the thread back (#548, #554), and q04 under 256 MiB passed four of four cold runs; stalls of 10-15 s still occur there. `ARNEB_S3_IO_THREADS` is a switch for that case, off by default (see [Configuration](/guide/configuration)).
- **No task-level retry (#248).** A query that loses a task fails, or reruns from the start under `retry_policy = "query"`. v0.3.4 adds the crate that will spool exchange output for it (#527), but nothing uses it yet. On a cluster, a query that loses a worker can still fail without being run again: the error of a task that lost its reader can arrive before the lost worker is known. Since v0.3.10 the coordinator then calls the workers of the query and finds one that refuses connections (#764, #784). A machine that disappears without refusing them is still found only by its missing heartbeats. Run such a query again.
- **Aggregate pushdown.** A high-cardinality `GROUP BY` can consume CPU and memory of the PostgreSQL, MySQL or ClickHouse server, or of the Elasticsearch or OpenSearch cluster (which answers with at most 10,000 groups). Set `aggregation_pushdown_enabled = false` on the catalog to run its aggregates in Arneb. See [Aggregate pushdown](/connectors/postgresql#aggregate-pushdown).
- **Large-scale validation.** TPC-H is cell-identical to Trino at SF10 and SF30, and TPC-DS at SF1 and SF30. Nothing larger than SF30 has been run.
- **Results are materialized for Trino clients.** A Trino-protocol query's result is collected in full before the first page is served, so very large results cost coordinator memory.

## Before go-live

- [ ] Sections 1-8 are checked on the cluster that will serve the team, not only on staging.
- [ ] Each BI tool the team uses connects to that cluster and runs its usual queries.
- [ ] `benchmarks/tpch/scripts/concurrency_soak.sh 5` passes on a staging cluster with the same limits and TPC-H data, so that 20 queries at once queue instead of failing.
- [ ] A worker pod delete during a query behaves as section 5 describes.
- [ ] Prometheus shows the cluster, and an alert fires when a worker is stopped.
