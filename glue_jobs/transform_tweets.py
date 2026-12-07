"""Raw tweets (CSV) -> validated, cleaned, partitioned Parquet.

Runs unchanged in two places:
  * AWS Glue (Spark 3.x):   job args --SOURCE_PATH, --TARGET_PATH, --QUARANTINE_PATH
  * Locally with PySpark:   python glue_jobs/transform_tweets.py --source ... --target ...

Pipeline stages
  1. read      multi-line CSV with quoted text
  2. dedupe    one row per tweet_id (keeps the highest-confidence label)
  3. validate  rule checks; failing rows go to a quarantine path with a reason
  4. clean     normalize text, extract hashtags/mentions/URLs, tidy categories
  5. write     Snappy Parquet partitioned by tweet_date and airline_key
"""
from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

VALID_SENTIMENTS = ["negative", "neutral", "positive"]
VALID_AIRLINES = ["American", "Delta", "Southwest", "United", "US Airways", "Virgin America"]
# Official handles each airline label should be addressed to. Used for a
# soft data-quality check: label vs. the handle the tweet actually mentions.
AIRLINE_HANDLES = {
    "American": ["@americanair"], "Delta": ["@delta", "@deltaassist"],
    "Southwest": ["@southwestair"], "United": ["@united"],
    "US Airways": ["@usairways"], "Virgin America": ["@virginamerica"],
}
TIMESTAMP_FORMATS = ["yyyy-MM-dd HH:mm:ss Z", "yyyy-MM-dd HH:mm:ss", "M/d/yy H:mm"]

URL_RE = r"https?://\S+"
# Explicit character classes instead of \w: these patterns are embedded in Spark
# SQL string literals, where backslash escapes are not reliably preserved.
MENTION_RE = "@[A-Za-z0-9_]+"
HASHTAG_RE = "#([A-Za-z0-9_]+)"


# --------------------------------------------------------------------------- read
def read_raw(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("multiLine", True)       # 138 tweets contain line breaks
        .option("escape", '"')
        .option("inferSchema", False)    # parse types explicitly below
        .csv(path)
    )


def cast_types(df: DataFrame) -> DataFrame:
    ts = F.coalesce(*[F.to_timestamp("tweet_created", f) for f in TIMESTAMP_FORMATS])
    return (
        df.withColumn("tweet_id", F.col("tweet_id").cast("long"))
        .withColumn("airline_sentiment_confidence", F.col("airline_sentiment_confidence").cast("double"))
        .withColumn("negativereason_confidence", F.col("negativereason_confidence").cast("double"))
        .withColumn("retweet_count", F.col("retweet_count").cast("int"))
        .withColumn("created_at", ts)
    )


# ------------------------------------------------------------------------- dedupe
def dedupe(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("tweet_id").orderBy(F.col("airline_sentiment_confidence").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# ----------------------------------------------------------------------- validate
def add_validation(df: DataFrame) -> DataFrame:
    """Attach `dq_error`: null when the row passes every rule, else the first failing rule."""
    rules = [
        (F.col("tweet_id").isNull(), "missing_tweet_id"),
        (F.col("text").isNull() | (F.trim("text") == ""), "empty_text"),
        (~F.col("airline_sentiment").isin(VALID_SENTIMENTS), "invalid_sentiment"),
        (~F.col("airline").isin(VALID_AIRLINES), "unknown_airline"),
        (~F.col("airline_sentiment_confidence").between(0, 1), "confidence_out_of_range"),
        (F.col("created_at").isNull(), "unparseable_timestamp"),
    ]
    expr = F.lit(None).cast("string")
    for cond, name in reversed(rules):
        expr = F.when(F.coalesce(cond, F.lit(True)), F.lit(name)).otherwise(expr)
    return df.withColumn("dq_error", expr)


def handle_matches_label() -> F.Column:
    """True when the tweet mentions an official handle of its labeled airline."""
    text = F.lower(F.col("text"))
    expr = F.lit(False)
    for airline, handles in AIRLINE_HANDLES.items():
        hit = F.lit(False)
        for h in handles:
            hit = hit | text.rlike(f"{h}([^a-z0-9_]|$)")
        expr = F.when(F.col("airline") == airline, hit).otherwise(expr)
    return expr


# -------------------------------------------------------------------------- clean
def clean_text_col(col: str = "text") -> F.Column:
    c = F.lower(F.col(col))
    c = F.regexp_replace(c, URL_RE, " ")
    c = F.regexp_replace(c, MENTION_RE, " ")
    c = F.regexp_replace(c, "&amp;", " and ")
    c = F.regexp_replace(c, r"[^a-z0-9#'\s]", " ")
    c = F.regexp_replace(c, r"#", "")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def tidy_reason(col: str = "negativereason") -> F.Column:
    mapping = {"longlines": "Long Lines", "Can't Tell": "Unclear"}
    expr = F.col(col)
    for raw, nice in mapping.items():
        expr = F.when(F.col(col) == raw, F.lit(nice)).otherwise(expr)
    return expr


def clean(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("text_clean", clean_text_col())
        .withColumn("word_count", F.size(F.split("text_clean", " ")))
        .withColumn("has_url", F.col("text").rlike(URL_RE))
        .withColumn("mention_count", F.size(F.expr(f"regexp_extract_all(text, '{MENTION_RE}', 0)")))
        .withColumn("hashtags", F.expr(f"regexp_extract_all(lower(text), '{HASHTAG_RE}', 1)"))
        .withColumn(
            "negative_reason",
            F.when(F.col("airline_sentiment") == "negative", tidy_reason()).otherwise(F.lit(None)),
        )
        .withColumn("is_negative", (F.col("airline_sentiment") == "negative").cast("int"))
        .withColumn("handle_matches_label", handle_matches_label())
        .withColumn("tweet_date", F.to_date("created_at"))
        .withColumn("tweet_hour", F.hour("created_at"))
        .withColumn("airline_key", F.lower(F.regexp_replace("airline", r"\s+", "_")))
        .select(
            "tweet_id", "created_at", "tweet_date", "tweet_hour", "airline", "airline_key",
            "airline_sentiment", "airline_sentiment_confidence", "is_negative",
            "negative_reason", "negativereason_confidence", "retweet_count",
            "text", "text_clean", "word_count", "has_url", "mention_count", "hashtags",
            "handle_matches_label",
            "user_timezone",
        )
    )


# -------------------------------------------------------------------------- run
def transform(spark: SparkSession, source: str) -> tuple[DataFrame, DataFrame, dict]:
    raw = read_raw(spark, source)
    typed = cast_types(raw)
    deduped = dedupe(typed)
    validated = add_validation(deduped).cache()
    good = clean(validated.filter("dq_error IS NULL"))
    bad = validated.filter("dq_error IS NOT NULL")

    stats = {
        "raw_rows": raw.count(),
        "duplicates_removed": raw.count() - deduped.count(),
        "quarantined_rows": bad.count(),
        "quarantine_reasons": {r["dq_error"]: r["count"] for r in bad.groupBy("dq_error").count().collect()},
    }
    stats["clean_rows"] = stats["raw_rows"] - stats["duplicates_removed"] - stats["quarantined_rows"]
    # Soft check (warn, don't drop): share of each airline's tweets that never
    # mention that airline's handle. A high value signals a labeling problem.
    mismatch = (good.groupBy("airline")
                .agg(F.round(100 * F.avg((~F.col("handle_matches_label")).cast("int")), 1).alias("pct"))
                .collect())
    stats["handle_mismatch_pct_by_airline"] = {r["airline"]: r["pct"] for r in sorted(mismatch)}
    stats["warnings"] = [
        f"{a}: {p}% of tweets do not mention the airline's handle"
        for a, p in stats["handle_mismatch_pct_by_airline"].items() if p > 20
    ]
    return good, bad, stats


def write(good: DataFrame, bad: DataFrame, target: str, quarantine: str) -> None:
    (good.repartition("tweet_date", "airline_key")
         .write.mode("overwrite")
         .option("compression", "snappy")
         .partitionBy("tweet_date", "airline_key")
         .parquet(target))
    bad.write.mode("overwrite").json(quarantine)


def parse_args(argv: list[str]) -> dict:
    try:  # Running inside AWS Glue
        from awsglue.utils import getResolvedOptions  # type: ignore

        a = getResolvedOptions(argv, ["SOURCE_PATH", "TARGET_PATH", "QUARANTINE_PATH"])
        return {"source": a["SOURCE_PATH"], "target": a["TARGET_PATH"], "quarantine": a["QUARANTINE_PATH"],
                "stats": None}
    except ImportError:
        p = argparse.ArgumentParser()
        p.add_argument("--source", default="data/raw/Tweets.csv")
        p.add_argument("--target", default="data/processed/tweets")
        p.add_argument("--quarantine", default="data/quarantine/tweets")
        p.add_argument("--stats", default="reports/pipeline_stats.json")
        return vars(p.parse_args(argv[1:]))


def main(argv: list[str]) -> None:
    args = parse_args(argv)
    spark = (SparkSession.builder.appName("transform-tweets")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    good, bad, stats = transform(spark, args["source"])
    write(good, bad, args["target"], args["quarantine"])
    print(json.dumps(stats, indent=2))
    if args.get("stats"):
        with open(args["stats"], "w") as fh:
            json.dump(stats, fh, indent=2)


if __name__ == "__main__":
    main(sys.argv)
