"""Token cost of an agent exploring TPC-H SF1 over `arneb mcp`, per row
format. See README.md."""
import json, sys, tiktoken
from arneb_mcp import Mcp
enc = tiktoken.get_encoding("o200k_base")
T = dict(catalog="memory", schema="default")
if len(sys.argv) != 2:
    sys.exit("usage: measure.py DATA_DIR (a directory of TPC-H Parquet files)")
DATA = sys.argv[1]
QUERIES = [
    # Aggregates an agent runs while exploring (small results).
    "SELECT l_returnflag, l_linestatus, count(*) AS n, sum(l_quantity) AS qty, avg(l_extendedprice) AS avg_price FROM lineitem GROUP BY 1, 2 ORDER BY 1, 2",
    "SELECT year(o_orderdate) AS y, o_orderpriority, count(*) AS orders, round(sum(o_totalprice), 2) AS total FROM orders GROUP BY 1, 2 ORDER BY 1, 2",
    "SELECT n_name, count(*) AS customers, round(avg(c_acctbal), 2) AS avg_balance FROM customer JOIN nation ON c_nationkey = n_nationkey GROUP BY n_name ORDER BY customers DESC",
    "SELECT c_custkey, c_name, c_mktsegment, round(sum(o_totalprice), 2) AS spent FROM customer JOIN orders ON o_custkey = c_custkey GROUP BY 1, 2, 3 ORDER BY spent DESC LIMIT 100",
    "SELECT p_brand, p_type, p_size, count(*) AS suppliers, min(ps_supplycost) AS cheapest FROM part JOIN partsupp ON ps_partkey = p_partkey WHERE p_size < 5 GROUP BY 1, 2, 3 ORDER BY suppliers DESC, 1, 2, 3 LIMIT 200",
]
BIG = "SELECT * FROM lineitem WHERE l_shipdate >= DATE '1998-01-01'"

def text(result):
    return "".join(c.get("text", "") for c in result["content"])

def run(fmt, page_through):
    m = Mcp([DATA])
    calls = []
    def call(name, args):
        if fmt is not None and name in ("submit_query", "fetch_results", "sample_table", "get_query_status"):
            args = dict(args, format=fmt)
        r = m.call(name, args)
        calls.append((name, text(r)))
        return r["structuredContent"]
    call("list_tables", T)
    for t in ["lineitem", "orders", "customer"]:
        call("describe_table", dict(T, table=t))
        call("sample_table", dict(T, table=t, rows=10))
    for t in ["customer", "orders"]:
        call("profile_table", dict(T, table=t))
    for q in QUERIES:
        s = call("submit_query", dict(sql=q, wait_ms=10000))
        cur = s["first_page"]["next_cursor"]
        while cur is not None:  # read every row of the small results
            p = call("fetch_results", dict(id=s["id"], cursor=int(cur)))
            cur = p["next_cursor"]
    # A large result: truncated at max_rows.
    s = call("submit_query", dict(sql=BIG, wait_ms=10000))
    if page_through:
        cur = s["first_page"]["next_cursor"]
        while cur is not None:
            p = call("fetch_results", dict(id=s["id"], cursor=int(cur)))
            cur = p["next_cursor"]
    else:
        # The first page carries `truncated_summary`; instead of paging,
        # ask the question with an aggregate.
        call("submit_query", dict(sql="SELECT l_shipmode, count(*) AS n, min(l_shipdate) AS first, max(l_shipdate) AS last, round(sum(l_extendedprice), 2) AS revenue FROM lineitem WHERE l_shipdate >= DATE '1998-01-01' GROUP BY 1 ORDER BY 1", wait_ms=10000))
    m.close()
    return calls

def tally(calls):
    b = sum(len(t.encode()) for _, t in calls)
    k = sum(len(enc.encode(t)) for _, t in calls)
    return len(calls), b, k

runs = {
    "json, page through the large result": run(None, True),
    "csv, page through the large result": run("csv", True),
    "markdown, page through the large result": run("markdown", True),
    "csv, first page + summary, then an aggregate (no paging)": run("csv", False),
}
base = tally(runs["json, page through the large result"])[2]
print(f"| Transcript | Tool calls | Bytes | Tokens (o200k proxy) | vs JSON |")
print("|---|---:|---:|---:|---:|")
for name, calls in runs.items():
    n, b, k = tally(calls)
    print(f"| {name} | {n} | {b:,} | {k:,} | {k/base:.0%} |")
# Per call kind, json vs csv (same calls).
print()
from collections import defaultdict
per = {}
for fmt in ["json, page through the large result", "csv, page through the large result", "markdown, page through the large result"]:
    d = defaultdict(int)
    for name, t in runs[fmt]:
        d[name] += len(enc.encode(t))
    per[fmt.split(",")[0]] = d
print("| Tool | json | csv | markdown |")
print("|---|---:|---:|---:|")
for tool in per["json"]:
    print(f"| {tool} | {per['json'][tool]:,} | {per['csv'][tool]:,} | {per['markdown'][tool]:,} |")
