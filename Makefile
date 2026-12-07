.PHONY: transform analysis benchmark all test lint clean

transform:
	python glue_jobs/transform_tweets.py --source data/raw/Tweets.csv --target data/processed/tweets

analysis:
	python scripts/run_analysis.py

benchmark:
	python scripts/benchmark_formats.py

all: transform analysis benchmark

test:
	pytest -q tests

lint:
	ruff check glue_jobs scripts tests

clean:
	rm -rf data/processed data/quarantine data/benchmark
