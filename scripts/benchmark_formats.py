"""CSV vs partitioned Parquet: what does the format change buy us?

Two measurements for each analysis query:
  1. Estimated Athena data scanned. Athena bills per byte scanned. For CSV it
     must read the whole object. For Parquet it reads only the column chunks a
     query references, in the partitions it can't prune. We compute that from
     the Parquet footers (pyarrow metadata), so no AWS account is needed.
  2. Local query latency in DuckDB (median of N runs) over the *same processed
     rows* stored as one CSV vs as partitioned Parquet.

    python scripts/benchmark_formats.py  ->  reports/benchmark.json
"""
from __future__ import annotations

import json
import statistics
import time
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
PARQUET = ROOT / "data" / "processed" / "tweets"
RAW_CSV = ROOT / "data" / "raw" / "Tweets.csv"
BENCH_CSV = ROOT / "data" / "benchmark" / "tweets_processed.csv"
SQL_DIR = ROOT / "sql" / "athena" / "analysis"
OUT = ROOT / "reports" / "benchmark.json"
RUNS = 25

# Columns each query reads, and any partition filter it applies.
QUERY_COLUMNS = {
    "q1_sentiment_by_airline": (["airline", "airline_sentiment", "is_negative"], None),
    "q2_top_complaints": (["airline_sentiment", "negative_reason"], None),
    "q3_complaints_by_airline": (["airline", "airline_sentiment", "negative_reason"], None),
    "q4_daily_trend": (["is_negative"], None),          # tweet_date is a partition key: free
    "q5_united_cancellations": (["negative_reason"], ("airline_key", "united")),
}


def parquet_files(partition_filter=None):
    files = sorted(PARQUET.glob("**/*.parquet"))
    if partition_filter:
        key, value = partition_filter
        files = [f for f in files if f"{key}={value}" in f.as_posix()]
    return files


def parquet_scan_bytes(columns, partition_filter=None) -> int:
    total = 0
    for f in parquet_files(partition_filter):
        meta = pq.ParquetFile(f).metadata
        for rg in range(meta.num_row_groups):
            group = meta.row_group(rg)
            for ci in range(group.num_columns):
                col = group.column(ci)
                if col.path_in_schema.split(".")[0] in columns:
                    total += col.total_compressed_size
    return total


def median_ms(con, sql: str) -> float:
    con.execute(sql).fetchall()                     # warm-up
    times = []
    for _ in range(RUNS):
        t = time.perf_counter()
        con.execute(sql).fetchall()
        times.append((time.perf_counter() - t) * 1000)
    return round(statistics.median(times), 2)


def main():
    BENCH_CSV.parent.mkdir(parents=True, exist_ok=True)
    pq_con = duckdb.connect()
    pq_con.execute(f"CREATE VIEW tweets_processed AS SELECT * FROM "
                   f"read_parquet('{PARQUET}/**/*.parquet', hive_partitioning=true)")
    pq_con.execute(f"COPY (SELECT * FROM tweets_processed) TO '{BENCH_CSV}' (HEADER)")

    csv_con = duckdb.connect()
    csv_con.execute(f"CREATE VIEW tweets_processed AS SELECT * FROM read_csv_auto('{BENCH_CSV}')")

    raw_bytes = RAW_CSV.stat().st_size
    parquet_total = sum(f.stat().st_size for f in parquet_files())
    report = {
        "storage_bytes": {"raw_csv": raw_bytes,
                          "processed_csv": BENCH_CSV.stat().st_size,
                          "processed_parquet_total": parquet_total,
                          "parquet_files": len(parquet_files())},
        "queries": {},
    }
    for f in sorted(SQL_DIR.glob("*.sql")):
        cols, part = QUERY_COLUMNS[f.stem]
        sql = f.read_text()
        scan = parquet_scan_bytes(cols, part)
        csv_ms, pq_ms = median_ms(csv_con, sql), median_ms(pq_con, sql)
        report["queries"][f.stem] = {
            "athena_scan_csv_bytes": raw_bytes,
            "athena_scan_parquet_bytes": scan,
            "scan_reduction_pct": round(100 * (1 - scan / raw_bytes), 1),
            "duckdb_csv_ms": csv_ms,
            "duckdb_parquet_ms": pq_ms,
            "latency_reduction_pct": round(100 * (1 - pq_ms / csv_ms), 1),
        }
    q = report["queries"].values()
    report["summary"] = {
        "median_scan_reduction_pct": statistics.median(x["scan_reduction_pct"] for x in q),
        "median_latency_reduction_pct": statistics.median(x["latency_reduction_pct"] for x in q),
    }
    OUT.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
