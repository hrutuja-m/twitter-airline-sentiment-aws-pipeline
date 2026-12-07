# Airline Sentiment: Serverless AWS Analytics Pipeline

[![CI](https://github.com/hrutuja-m/twitter-airline-sentiment-aws-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/hrutuja-m/twitter-airline-sentiment-aws-pipeline/actions/workflows/ci.yml)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C)
![AWS](https://img.shields.io/badge/AWS-S3%20%C2%B7%20Glue%20%C2%B7%20Athena%20%C2%B7%20QuickSight-FF9900)
![IaC](https://img.shields.io/badge/IaC-CloudFormation-blueviolet)
![License](https://img.shields.io/badge/license-MIT-green)

This pipeline takes **14,640 raw customer tweets about six US airlines** and turns them into query-ready analytics tables.

- **Storage:** raw files in S3.
- **Transform:** a PySpark job on AWS Glue that removes duplicates, validates rows, cleans the text and writes partitioned Parquet.
- **Query:** Amazon Athena.
- **Dashboard:** Amazon QuickSight.

All the AWS resources are defined in CloudFormation and deploy with one script. The same Glue script and SQL also run locally, which is how the results below were produced.

```mermaid
flowchart LR
    A[Tweets.csv<br/>14,640 rows] -->|upload| B[(S3 raw/)]
    B --> C[Glue Spark job<br/>dedupe · validate · clean]
    C -->|valid rows| D[(S3 processed/<br/>Snappy Parquet<br/>tweet_date / airline_key)]
    C -->|failed rules| E[(S3 quarantine/<br/>JSON + reason)]
    D --> F[Athena<br/>partition projection]
    F --> G[QuickSight dashboard]
    F --> H[SQL analyses]
```

## Results

### Data quality

From [`reports/pipeline_stats.json`](reports/pipeline_stats.json):

| Stage | Rows |
|---|---:|
| Raw tweets read (including 138 with line breaks inside the text) | 14,640 |
| Duplicate `tweet_id`s removed | 155 |
| Rows quarantined by validation rules | 0 |
| **Clean rows written to Parquet** | **14,485** |

**The pipeline caught a labeling error in the source data.** A soft check compares each tweet's airline label with the handle the tweet actually mentions. It flagged that **99.7% of tweets labeled "Delta" are addressed to @JetBlue, not @Delta**, which is a known problem with this Kaggle dataset. The pipeline keeps these rows but marks them with a `handle_matches_label` column and adds a warning to the run stats, so analysts don't read "Delta" results as being about Delta.

### What the customers said

The SQL is in [`sql/athena/analysis/`](sql/athena/analysis) and the outputs are in [`reports/query_results/`](reports/query_results).

- **US Airways has the highest share of negative tweets, at 77.7%**, followed by American (71.6%) and United (68.9%). Virgin America has the lowest, at 35.9%.
- **Customer service is the #1 complaint, at 31.7%** of negative tweets. Late flights come next at 18.2%, then cancellations at 9.1%. Customer service is the top complaint for five of the six airlines. The exception is the "Delta" (really JetBlue) group, where late flights come first.
- **Volume doubled on Feb 22–23** (from about 1,400 to over 3,000 tweets a day) and the negative share peaked at 73.6%. United's cancelled-flight complaints rose about 3.5× in the same window, from 14 a day to 50.

<p align="center">
  <img src="reports/figures/sentiment_by_airline.png" width="49%">
  <img src="reports/figures/top_complaints.png" width="49%">
</p>
<p align="center"><img src="reports/figures/daily_trend.png" width="60%"></p>

### Why Parquet and partitions

From [`reports/benchmark.json`](reports/benchmark.json), via `make benchmark`:

| Query | Athena data scanned: CSV | Parquet | Reduction | Local latency: CSV → Parquet |
|---|---:|---:|---:|---:|
| Sentiment by airline | 3.2 MB | 16 KB | 99.5% | 69 → 12 ms |
| Top complaints | 3.2 MB | 24 KB | 99.3% | 67 → 14 ms |
| Top complaint per airline | 3.2 MB | 27 KB | 99.2% | 68 → 18 ms |
| Daily trend | 3.2 MB | 5 KB | 99.8% | 64 → 12 ms |
| United cancellations (partition-pruned) | 3.2 MB | 4 KB | 99.9% | 66 → 8 ms |

- **Data scanned** is what Athena bills for. CSV forces a full read every time. Parquet reads only the columns a query uses, and the `tweet_date` and `airline_key` partitions let it skip whole folders. The Parquet figures are calculated from the Parquet file metadata.
- **Latency** is measured locally with DuckDB: the same rows stored as CSV versus as Parquet, median of 25 runs. The exact milliseconds vary by machine, but the median improvement was about 81%.
- **Honest caveat:** Athena bills at least 10 MB per query, so at 3 MB both formats cost the same today. The design pays off as data grows. At 10 GB of tweets, the same ~99% reduction is the difference between scanning 10 GB and about 50 MB per query.

## Repository layout

```text
├── glue_jobs/transform_tweets.py    # the Spark job: runs on AWS Glue or locally, unchanged
├── sql/athena/
│   ├── 01_create_database.sql
│   ├── 02_raw_tweets.sql            # external table over raw CSV (OpenCSVSerde)
│   ├── 03_tweets_processed.sql      # Parquet table with partition projection
│   └── analysis/q1…q5_*.sql         # analyses (ANSI SQL: same files run in Athena and DuckDB)
├── infra/cloudformation.yaml        # S3, IAM role, Glue DB + job, Athena workgroup w/ 1 GB scan cap
├── scripts/
│   ├── deploy_aws.sh                # deploy stack → upload → run Glue → create tables → run queries
│   ├── teardown_aws.sh              # delete everything
│   ├── run_analysis.py              # run analyses locally (DuckDB) + build figures
│   └── benchmark_formats.py         # CSV vs Parquet scan bytes + latency
├── tests/test_transform.py          # 9 PySpark tests: dedupe, rules, cleaning, partitions
├── reports/                         # generated: stats, query results, benchmark, figures
└── docs/                            # data dictionary, QuickSight guide, design notes
```

## Run it locally

You need Python 3.10+ and Java 17+ (for Spark).

```bash
git clone https://github.com/hrutuja-m/twitter-airline-sentiment-aws-pipeline.git
cd twitter-airline-sentiment-aws-pipeline
pip install -r requirements.txt
# Put Kaggle's "Twitter US Airline Sentiment" Tweets.csv in data/raw/
make all          # transform → analyses → benchmark → figures
make test         # 9 Spark unit tests
```

## Deploy on AWS

You need AWS CLI v2 with credentials (`aws configure`). It costs a few cents per run: two Glue G.1X workers for about a minute, and Athena scans of a few MB.

```bash
./scripts/deploy_aws.sh airline-sentiment us-east-1
#  ==> stack deployed → data + script uploaded → Glue job SUCCEEDED
#  ==> tables created → 5 analysis queries run (prints Athena bytes scanned per query)
./scripts/teardown_aws.sh airline-sentiment us-east-1    # clean up
```

Then connect QuickSight to the Athena workgroup by following [`docs/quicksight.md`](docs/quicksight.md).

## Design decisions

- **One script for Glue and local runs.** `transform_tweets.py` uses Glue's `getResolvedOptions` when it's running inside Glue and falls back to `argparse` everywhere else. CI tests exactly the code that runs in the cloud.
- **Quarantine, don't drop.** Rows that fail a rule go to `quarantine/` with a reason (`invalid_sentiment`, `unknown_airline`, `confidence_out_of_range`, `unparseable_timestamp`, and so on), so nothing disappears without a trace. Tests prove each rule fires.
- **Hard rules and soft checks.** Broken records are quarantined. Suspicious but usable patterns, like the Delta/JetBlue mismatch, are flagged and kept.
- **Partition projection** instead of a Glue crawler, so new dates are queryable right away with no `MSCK REPAIR`.
- **Cost guardrails.** The Athena workgroup caps each query at 1 GB scanned, and old query results expire after 7 days.

More detail is in [`docs/design.md`](docs/design.md).

## Data

The data is [Twitter US Airline Sentiment](https://www.kaggle.com/datasets/crowdflower/twitter-airline-sentiment) (CrowdFlower / Figure Eight, February 2015), released under CC BY-NC-SA 4.0. It isn't committed here, so download it from Kaggle.

## License

The code is MIT licensed. See [LICENSE](LICENSE).
