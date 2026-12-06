## ADDED Requirements

### Requirement: MySQL TPC-H seed
The local environment SHALL provide a `mysql-tpch-seed` compose profile. It
SHALL load `nation`, `region`, `customer`, `supplier`, `part` and `partsupp`
into the `mysql` service under the Hive seed's schema name plus `_mixed`, in a
database created with the `utf8mb4_0900_bin` collation, at the scale factor
given by `TPCH_SF`. It SHALL use the table script the PostgreSQL seed uses and
add each table's TPC-H primary key. Re-running the seed SHALL replace the
tables.

#### Scenario: Seeded data matches the Hive seed
- **WHEN** the seed and the Hive seed run at the same `TPCH_SF` and `TPCH_DECIMAL`
- **THEN** every dimension table in `mysql.<schema>_mixed` has the Hive table's row count

### Requirement: MySQL mixed-layout query set
`benchmarks/tpch/queries-mixed-mysql/` SHALL hold the 22 TPC-H queries with
dimensions qualified as `mysql.tpch_mixed.<table>` and facts as
`hive.tpch.<table>`, produced by the mixed-layout generator with
`--remote-catalog mysql`. `benchmarks/tpch/tpch-mixed-mysql.toml` SHALL mount
the catalogs as `hive` and `mysql`, the bundled Trino's names.

#### Scenario: Generator is reproducible
- **WHEN** the generator runs with `--remote-catalog mysql --check` on an unchanged `queries/` directory
- **THEN** it reports `queries-mixed-mysql/` up to date

### Requirement: MySQL mixed-layout correctness gate
The correctness gate SHALL accept `--layout mixed-mysql`. Phase 3 M4 F3 SHALL
be accepted only when all 22 queries are cell-identical to Trino's `mysql`
catalog over the same database, at SF1 or larger, standalone and distributed
(a coordinator and two workers). The change SHALL record which remote queries
carried string predicates and dynamic filters, from Arneb's `arneb::rdbms`
debug events.

#### Scenario: 22/22 standalone
- **WHEN** the gate runs `--layout mixed-mysql` against a standalone Arneb
- **THEN** every query reports cell-identical to Trino

#### Scenario: 22/22 distributed
- **WHEN** the gate runs `--layout mixed-mysql` against a coordinator with two workers
- **THEN** every query reports cell-identical to Trino

#### Scenario: Case-insensitive copy
- **WHEN** the dimensions are copied into a `utf8mb4_0900_ai_ci` database and the gate runs against it
- **THEN** every query reports cell-identical to Trino and no remote query carries a string predicate
