import csv
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "glue_jobs"))

import transform_tweets as tt
from pyspark.sql import SparkSession

HEADER = ["tweet_id", "airline_sentiment", "airline_sentiment_confidence", "negativereason",
          "negativereason_confidence", "airline", "airline_sentiment_gold", "name",
          "negativereason_gold", "retweet_count", "text", "tweet_coord", "tweet_created",
          "tweet_location", "user_timezone"]


def row(tid, sentiment="negative", conf="1.0", reason="Late Flight", airline="United",
        text="@united my flight is late again http://t.co/abc #fail", created="2/22/15 12:50"):
    return [tid, sentiment, conf, reason, "0.9", airline, "", "user", "", "0", text, "", created, "", ""]


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def sample_csv(tmp_path):
    rows = [
        row("1"),
        row("1", conf="0.6"),                                   # duplicate, lower confidence
        row("2", sentiment="positive", reason="", text="@SouthwestAir great crew!\nThanks",
            airline="Southwest"),                               # multi-line text
        row("3", reason="longlines", airline="US Airways"),
        row("4", sentiment="angry"),                            # invalid sentiment
        row("5", conf="1.7"),                                   # confidence out of range
        row("6", airline="JetBlue"),                            # unknown airline
        row("7", created="not a date"),                         # bad timestamp
        row("8", created="2015-02-24 11:35:52 -0800"),          # original Kaggle format
    ]
    p = tmp_path / "tweets.csv"
    with p.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(HEADER)
        w.writerows(rows)
    return str(p)


def test_counts_add_up(spark, sample_csv):
    good, _, stats = tt.transform(spark, sample_csv)
    assert stats["raw_rows"] == 9
    assert stats["duplicates_removed"] == 1
    assert stats["quarantined_rows"] == 4
    assert stats["clean_rows"] == good.count() == 4


def test_dedupe_keeps_highest_confidence(spark, sample_csv):
    good, _, _ = tt.transform(spark, sample_csv)
    assert good.filter("tweet_id = 1").first()["airline_sentiment_confidence"] == 1.0


def test_quarantine_reasons(spark, sample_csv):
    _, _, stats = tt.transform(spark, sample_csv)
    assert stats["quarantine_reasons"] == {
        "invalid_sentiment": 1, "confidence_out_of_range": 1,
        "unknown_airline": 1, "unparseable_timestamp": 1,
    }


def test_text_cleaning(spark, sample_csv):
    good, _, _ = tt.transform(spark, sample_csv)
    r = good.filter("tweet_id = 1").first()
    assert r["text_clean"] == "my flight is late again fail"
    assert r["has_url"] is True
    assert r["mention_count"] == 1
    assert r["hashtags"] == ["fail"]


def test_multiline_text_survives(spark, sample_csv):
    good, _, _ = tt.transform(spark, sample_csv)
    r = good.filter("tweet_id = 2").first()
    assert r["text_clean"] == "great crew thanks"
    assert r["negative_reason"] is None          # only negative tweets carry a reason


def test_reason_tidying_and_partition_key(spark, sample_csv):
    good, _, _ = tt.transform(spark, sample_csv)
    r = good.filter("tweet_id = 3").first()
    assert r["negative_reason"] == "Long Lines"
    assert r["airline_key"] == "us_airways"


def test_both_timestamp_formats_parse(spark, sample_csv):
    good, _, _ = tt.transform(spark, sample_csv)
    dates = {r["tweet_id"]: str(r["tweet_date"]) for r in good.collect()}
    assert dates[1] == "2015-02-22"
    assert dates[8] == "2015-02-24"


def test_write_creates_partitions(spark, sample_csv, tmp_path):
    good, bad, _ = tt.transform(spark, sample_csv)
    target, quarantine = tmp_path / "out", tmp_path / "q"
    tt.write(good, bad, str(target), str(quarantine))
    parts = {p.name for p in target.glob("tweet_date=*")}
    assert "tweet_date=2015-02-22" in parts
    assert list(target.glob("tweet_date=2015-02-22/airline_key=united/*.parquet"))
    assert list(quarantine.glob("*.json"))


def test_handle_mismatch_check(spark, sample_csv):
    good, _, stats = tt.transform(spark, sample_csv)
    assert good.filter("tweet_id = 1").first()["handle_matches_label"] is True      # @united / United
    assert good.filter("tweet_id = 3").first()["handle_matches_label"] is False     # @united / US Airways
    assert stats["handle_mismatch_pct_by_airline"]["US Airways"] == 100.0
    assert any("US Airways" in w for w in stats["warnings"])
