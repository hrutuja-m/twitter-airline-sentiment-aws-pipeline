# Design notes

## Why this architecture
- **Serverless end to end.** S3, Glue, Athena and QuickSight all bill per use, with no clusters to keep running. For a batch of tweets that arrives occasionally, that's the cheapest correct choice.
- **Glue (Spark), not Lambda.** Spark handles multi-line quoted CSV, window functions for deduplication and partitioned writes out of the box, and the same code scales from 3 MB to hundreds of GB.

## Partitioning
- The keys are `tweet_date` (time-range filters, daily trends) and `airline_key` (per-airline drill-downs).
- 49 partitions × about 50 KB is small-file territory, which is acceptable for a 3 MB demo. At production volume, we'd partition by date only, or compact with `repartition(n)` per day.
- Partition projection computes partition locations from table properties, so no crawler or `MSCK REPAIR` is needed when new days land.

## Data quality strategy
| Kind | Example | Action |
|---|---|---|
| Duplicate | Same `tweet_id` twice (155 rows) | Keep the highest-confidence label |
| Hard failure | Unknown airline, bad timestamp | Quarantine with a reason |
| Soft warning | Label doesn't match the mentioned handle (Delta → @JetBlue, 99.7%) | Keep, flag the column, add a warning to the run stats |

## Benchmark method
- **Athena scan bytes:** CSV equals the object size (Athena must read it all). Parquet is the sum of `total_compressed_size` for the column chunks a query references, in the partitions it can't prune, read from the Parquet footers.
- **Latency:** DuckDB on one machine, median of 25 runs after a warm-up, comparing the *same processed rows* stored as CSV and as Parquet. It's a format comparison, not an Athena timing.
- **Athena's 10 MB minimum** per query means the cost benefit only appears at scale. That's stated in the README rather than overclaimed.

## What I'd add next
- An S3 event → EventBridge → Glue trigger, so each new upload processes itself.
- Glue Data Quality (DQDL) rules alongside the Spark checks, published to CloudWatch.
- A sentiment model on `text_clean` (for example, TF-IDF with logistic regression as a baseline) to score new, unlabeled tweets.
