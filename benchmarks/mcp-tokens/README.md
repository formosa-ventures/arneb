# Token cost of MCP results

How many tokens an agent reads while exploring TPC-H SF1 through
`arneb mcp`, per row `format` (issue #378, A2).

## Run

```bash
TPCH_SF=1 ./benchmarks/tpch/scripts/generate_sf001.sh   # or any TPC-H Parquet set
python3 -m venv .venv && .venv/bin/pip install tiktoken
cargo build --release --bin arneb
ARNEB_BIN=target/release/arneb .venv/bin/python benchmarks/mcp-tokens/measure.py benchmarks/tpch/data/sf001
```

`generate_sf001.sh` writes to `data/sf001` whatever `TPCH_SF` is.

## The transcript

What an agent does on a new dataset, with the same calls in each run:
`list_tables`; `describe_table` and a 10-row `sample_table` on `lineitem`,
`orders` and `customer`; `profile_table` on `customer` and `orders`; five
aggregate queries (4 to 200 rows each, every page read); then
`SELECT * FROM lineitem WHERE l_shipdate >= DATE '1998-01-01'`, which is
truncated at the default `max_rows` (1000). The last run reads that
statement's first page, which carries `truncated_summary`, then asks its
question with an aggregate instead of paging through the 1000 kept rows.
The script does not decide anything from the summary; it measures what
not paging costs.

Tokens are the text content of each tool result (`content`), assuming
that is what the client gives the model. `structuredContent` is not
counted: it repeats the body, and in csv and markdown mode the rows too. They are counted with `tiktoken`'s `o200k_base`, a proxy: it is
not Claude's tokenizer, so absolute counts differ, but the ratios between
runs are what matter here.

## Results (2026-12-04, SF1, a build of main with #432)

| Transcript | Tool calls | Bytes | Tokens (o200k proxy) | vs JSON |
|---|---:|---:|---:|---:|
| json, page through the large result | 19 | 177,843 | 80,821 | 100% |
| csv, page through the large result | 19 | 159,512 | 77,708 | 96% |
| markdown, page through the large result | 19 | 198,666 | 93,965 | 116% |
| csv, first page + summary, then an aggregate (no paging) | 16 | 60,320 | 27,082 | 34% |

| Tool | json | csv | markdown |
|---|---:|---:|---:|
| list_tables | 48 | 48 | 48 |
| describe_table | 584 | 584 | 584 |
| sample_table | 2,421 | 2,469 | 2,830 |
| profile_table | 685 | 675 | 685 |
| submit_query | 23,971 | 23,078 | 27,725 |
| fetch_results | 53,112 | 50,854 | 62,093 |

What this says:

- **Format matters little.** JSON rows are already arrays of values with
  no keys, so CSV saves only brackets and quotes: 4% of the tokens (10% of
  the bytes). Markdown's pipes cost 16% more than JSON. It is for showing
  rows to a person.
- **Not paging is what saves.** Two thirds of the JSON transcript is the
  1000 rows of one truncated statement. Asking with an aggregate instead
  brings the whole transcript to a third of the JSON tokens (35% of the
  same transcript in CSV, so the saving is not the format).
- `describe_table`, `profile_table` and `list_tables` are small next to
  rows.

Which rows a `SELECT *` keeps depends on scan order, so totals move by a
few hundred tokens between runs.
