# arneb

[Arneb](https://arneb.io)'s SQL engine in Python. Query Parquet, CSV,
pandas, polars and Arrow data with Trino SQL in your own process, with no
server, or run the same calls against a remote Arneb cluster.

```python
import arneb

conn = arneb.connect()
conn.register_parquet("trips", "data/trips.parquet")

result = conn.sql("SELECT vendor, count(*) AS n FROM trips GROUP BY 1 ORDER BY 2 DESC")
result.to_arrow()   # pyarrow.Table, zero-copy (Arrow PyCapsule interface)
result.df()         # pandas DataFrame
result.pl()         # polars DataFrame
result.fetchall()   # [(vendor, n), ...]

conn.sql("SELECT * FROM 'data/2026-*.parquet' WHERE fare > ?", [20.0]).pl()
```

Register a pandas, polars or pyarrow object as a table:

```python
import pandas as pd

conn.register("zones", pd.read_csv("zones.csv"))
conn.sql("SELECT z.borough, count(*) FROM trips t JOIN zones z ON t.zone = z.id GROUP BY 1").df()
```

A remote cluster, over its HTTP API (`/api/v2`), returns the same results:

```python
cluster = arneb.remote("https://arneb.example.com:6432", token="arneb_…")
cluster.sql("SELECT * FROM datalake.tpch.nation").df()
```

Both connections are DB-API 2.0 connections (`paramstyle = "qmark"`):

```python
cur = conn.cursor()
cur.execute("SELECT name FROM people WHERE id = ?", [42])
cur.fetchone()
```

- The GIL is released while a statement runs; Ctrl-C stops it.
- Errors are the DB-API classes (`ProgrammingError`, `DataError`,
  `OperationalError`, ...); an embedded error carries the SQLSTATE the
  server would send (`err.sqlstate`).
- `pyarrow`, `pandas` and `polars` are optional: install
  `arneb[pyarrow]`, `arneb[pandas]` or `arneb[polars]`.

Documentation: <https://arneb.io/guide/python>.
License: Apache-2.0.
