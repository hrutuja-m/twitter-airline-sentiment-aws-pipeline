"""Run the Athena analysis SQL locally against the processed Parquet with DuckDB.

The queries in sql/athena/analysis/ use ANSI SQL that both Athena (Trino) and
DuckDB accept, so the same files run in the cloud and on a laptop.

    python scripts/run_analysis.py   ->  reports/query_results/*.csv + reports/figures/*.png
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
PARQUET = ROOT / "data" / "processed" / "tweets"
SQL_DIR = ROOT / "sql" / "athena" / "analysis"
OUT = ROOT / "reports" / "query_results"
FIG = ROOT / "reports" / "figures"

RED, GREY, GREEN, BLUE = "#DC2626", "#9CA3AF", "#16A34A", "#2563EB"
plt.rcParams.update({"figure.dpi": 130, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": 0.25, "font.size": 10})


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"""
        CREATE VIEW tweets_processed AS
        SELECT * FROM read_parquet('{PARQUET}/**/*.parquet', hive_partitioning = true)
    """)
    return con


def run_all(con) -> dict:
    OUT.mkdir(parents=True, exist_ok=True)
    results = {}
    for f in sorted(SQL_DIR.glob("*.sql")):
        df = con.execute(f.read_text()).df()
        df.to_csv(OUT / f"{f.stem}.csv", index=False)
        results[f.stem] = df
        print(f"\n== {f.stem}\n{df.to_string(index=False)}")
    return results


def _save(fig, name):
    FIG.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(FIG / name, bbox_inches="tight")
    plt.close(fig)


def figures(r: dict) -> None:
    s = r["q1_sentiment_by_airline"].set_index("airline").sort_values("negative_pct")
    shares = s[["negative", "neutral", "positive"]].div(s["tweets"], axis=0) * 100
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    left = 0
    for col, color in [("negative", RED), ("neutral", GREY), ("positive", GREEN)]:
        ax.barh(shares.index, shares[col], left=left, color=color, label=col.title())
        left = left + shares[col]
    for i, (pct, n) in enumerate(zip(s["negative_pct"], s["tweets"])):
        ax.text(1, i, f"{pct:.0f}% neg · n={n:,}", va="center", color="white", fontsize=8.5, weight="bold")
    ax.set(xlabel="Share of tweets (%)", title="Sentiment mix by airline  (*Delta label: 99.7% of tweets address @JetBlue)", xlim=(0, 100))
    ax.set_yticks(range(len(shares)), [a + "*" if a == "Delta" else a for a in shares.index])
    ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.18))
    _save(fig, "sentiment_by_airline.png")

    c = r["q2_top_complaints"].sort_values("complaints")
    fig, ax = plt.subplots(figsize=(7.5, 3.8))
    colors = [GREY if x == "Unclear" else RED for x in c["negative_reason"]]
    ax.barh(c["negative_reason"], c["complaints"], color=colors)
    for i, (n, p) in enumerate(zip(c["complaints"], c["share_pct"])):
        ax.text(n, i, f" {n:,} ({p:.0f}%)", va="center", fontsize=8.5)
    ax.set(xlabel="Negative tweets", title="Top complaint categories")
    ax.set_xlim(0, c["complaints"].max() * 1.2)
    _save(fig, "top_complaints.png")

    d = r["q4_daily_trend"]
    fig, ax1 = plt.subplots(figsize=(7.5, 3.4))
    ax1.bar(d["tweet_date"].astype(str), d["tweets"], color=BLUE, alpha=0.35, label="Tweets")
    ax1.set_ylabel("Tweets per day")
    ax2 = ax1.twinx()
    ax2.plot(d["tweet_date"].astype(str), d["negative_pct"], color=RED, marker="o", lw=2, label="Negative %")
    ax2.set_ylabel("Negative share (%)")
    ax2.set_ylim(0, 100)
    ax2.grid(False)
    ax1.set_title("Daily volume and negative share")
    ax1.tick_params(axis="x", rotation=35)
    _save(fig, "daily_trend.png")


def main():
    con = connect()
    figures(run_all(con))


if __name__ == "__main__":
    main()
