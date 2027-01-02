---
layout: home

hero:
  name: Arneb
  text: One SQL engine, from your laptop to a cluster
  tagline: Trino's SQL, written in Rust on Apache Arrow. Embed it, run it as a command, serve it to a team, or federate a data lake with PostgreSQL — the same engine, the same answers as Trino.
  actions:
    - theme: brand
      text: Get Started
      link: /guide/quickstart
    - theme: alt
      text: The Story — Phase 1 to 3
      link: /story/
    - theme: alt
      text: GitHub
      link: https://github.com/formosa-ventures/arneb

features:
  - title: "Phase 1 — One node"
    details: A parser, planner and Arrow executor behind the PostgreSQL wire protocol. psql, DBeaver, JDBC and psycopg2 connect with no special driver and query Parquet and CSV files.
    link: /story/phase-1
    linkText: How it started
  - title: "Phase 2 — Many nodes, faster than Trino"
    details: Coordinator and workers over Arrow Flight, the full SQL surface and 148 Trino functions. TPC-H 22/22 cell-identical to Trino; 2.3× faster at SF10 at a seventh of the memory, 4.6× faster at SF30.
    link: /story/phase-2
    linkText: How it scaled
  - title: "Phase 3 — Safe to share, federated, everywhere"
    details: Memory limits, TLS, passwords and access rules; PostgreSQL joined with Hive and Iceberg; fail-clean workers, metrics and Helm; an HTTP API and MCP for agents; and the engine as a crate, a CLI and a stdio MCP server.
    link: /story/phase-3
    linkText: Where it is now
---

## Pick your size

The same engine runs in four places. Start with the one you need; nothing
changes in the SQL when you move to the next.

| | Start with | Read |
|---|---|---|
| **In your Rust program** | `arneb::Connection::open_in_memory()?.sql("...")` | [Embedding in Rust](/guide/embedding) |
| **On your laptop** | `arneb sql 'data/*.parquet' zones.csv`, or `arneb sql --db ./analytics` to keep tables | [Install](/guide/install), [SQL from the Command Line](/guide/sql-cli) |
| **For your AI agent** | `claude mcp add arneb -- arneb mcp --read-only ./data` | [MCP Server](/guide/mcp) |
| **For your team** | `arneb serve --config arneb.toml`, then `psql` or `trino` | [Quickstart](/guide/quickstart), [Distributed Mode](/guide/distributed), [Kubernetes](/guide/kubernetes) |

## Query files with no table to register

```sql
SELECT z.borough, count(*) AS trips
FROM 's3://taxi/2026/*.parquet' t
JOIN read_csv('zones.csv') z ON t.zone = z.id
GROUP BY 1
ORDER BY 2 DESC;

COPY (SELECT * FROM read_json('events/*.ndjson') WHERE kind = 'click')
TO 'clicks.parquet';
```

Globs, `union_by_name`, row-group pruning and pushdown; local disk, S3, GCS
and Azure. See [Reading Files](/sql/files).

## Join a data lake with PostgreSQL

```sql
SELECT c.segment, sum(o.total) AS revenue
FROM datalake.sales.orders o          -- Hive or Iceberg, Parquet on S3
JOIN crm.public.customers c           -- PostgreSQL
  ON o.customer_id = c.id
WHERE c.region = 'APAC'
GROUP BY 1;
```

Filters, projections, aggregates and TopN go to PostgreSQL; join keys known
only at run time reach its `WHERE` as an `IN` list. With TPC-H's dimensions in
PostgreSQL and its facts in Hive, all 22 queries are cell-identical to Trino.
See [Cross-source joins](/connectors/postgresql#cross-source-joins).

## Same answers as Trino, a fraction of the cost

| | Arneb vs Trino |
|---|---|
| TPC-H correctness | **22/22 cell-identical**, single-node, distributed and federated |
| TPC-DS correctness | **103/103 cell-identical** at SF1 and SF30 |
| TPC-H SF10, warm | **2.3× faster**, at **0.14×** the peak memory |
| TPC-H SF30, cold | **4.6× faster**, at **0.21×** the peak memory |
| TPC-DS SF30, cold | **6.7× faster**, at **0.14×** the peak memory |
| Idle three-node cluster | **0.07 GB** against 1.99 GB of JVM heap |

See [Performance](/guide/performance) for every query and the method.

## Run it for a team

TLS and passwords on both client protocols, per-user [access rules](/guide/access-control),
a query queue, per-query memory limits with spill, and statement timeouts.
Workers that fail are reported by name instead of hanging queries; workers
drain on SIGTERM for rolling upgrades. Prometheus metrics, a slow-query log
and `system.runtime.queries` show what is running. Check the
[Production Checklist](/guide/production-checklist) before you share it.
