---
layout: home

hero:
  name: Arneb
  text: Distributed SQL Query Engine
  tagline: A Trino alternative built in Rust. Federated queries across heterogeneous data sources, served over the PostgreSQL wire protocol and Trino's client protocol.
  actions:
    - theme: brand
      text: Get Started
      link: /guide/quickstart
    - theme: alt
      text: GitHub
      link: https://github.com/formosa-ventures/arneb
    - theme: alt
      text: Release notes
      link: https://github.com/formosa-ventures/arneb/releases/latest

features:
  - title: Faster and Leaner than Trino
    details: On all 22 TPC-H queries, cell-identical results. SF10 2.3× faster warm at about a seventh of Trino's peak memory; SF30 3.5× faster cold at 0.22× the memory. All 103 TPC-DS queries are cell-identical to Trino at SF1.
    link: /guide/performance
    linkText: See the numbers
  - title: Arrow-Native
    details: All intermediate data in Apache Arrow columnar format. No row-by-row processing.
  - title: PostgreSQL Compatible
    details: Full Simple and Extended Query protocol and a queryable pg_catalog. psql, psycopg2, psycopg 3, SQLAlchemy and dbt-postgres are checked in CI.
  - title: Trino Client Compatible
    details: Trino's REST protocol for the trino CLI, Trino JDBC and trino-python-client. Superset's SQLAlchemy dialect and dbt-trino are checked in CI.
    link: /guide/clients
    linkText: Client compatibility
  - title: Federated Queries
    details: Query CSV and Parquet files, S3/GCS/Azure object stores, Hive Metastore catalogs (Parquet, ORC, partitioned and Iceberg tables) and PostgreSQL databases from a single SQL interface, and join across them in one statement.
    link: /connectors/postgresql#cross-source-joins
    linkText: Cross-source joins
  - title: Query Files, or Embed It
    details: read_parquet, read_csv and FROM 'path' query Parquet and CSV files on disk or in an object store with no table to register. The arneb crate runs the same engine inside a Rust program, with no server.
    link: /sql/files
    linkText: Reading files
  - title: Distributed Execution
    details: Coordinator-worker architecture with Apache Arrow Flight RPC. Release images and a Helm chart; workers drain on SIGTERM for rolling upgrades.
    link: /guide/kubernetes
    linkText: Deploy on Kubernetes
  - title: Secure and Governed
    details: TLS and password authentication on both client protocols, file-based access control per user, a secret plus TLS between nodes, a query queue, per-query memory limits and statement timeouts.
    link: /guide/configuration#admission-control
    linkText: Configure it
  - title: Observable and Fail-Safe
    details: Prometheus metrics, a slow-query log, a Grafana dashboard and system.runtime.queries; a lost worker fails its queries with a clear error, or re-runs them with query retry on.
    link: /guide/observability
    linkText: Monitor it
---
