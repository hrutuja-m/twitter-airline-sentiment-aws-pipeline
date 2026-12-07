# Data dictionary: `airline_sentiment.tweets_processed`

Snappy Parquet in `s3://<bucket>/processed/tweets/tweet_date=YYYY-MM-DD/airline_key=<key>/`.

| Column | Type | Description |
|---|---|---|
| `tweet_id` | bigint | Unique tweet ID (deduplicated) |
| `created_at` | timestamp | Tweet time, parsed from either the `M/d/yy H:mm` or the `yyyy-MM-dd HH:mm:ss Z` format |
| `tweet_date` | string (partition) | Date of `created_at` |
| `tweet_hour` | int | Hour of `created_at` (0–23) |
| `airline` | string | Airline label: American, Delta, Southwest, United, US Airways or Virgin America |
| `airline_key` | string (partition) | Lower-case, underscore form of `airline` |
| `airline_sentiment` | string | `negative` / `neutral` / `positive` (crowd-labeled) |
| `airline_sentiment_confidence` | double | Label confidence, 0–1 |
| `is_negative` | int | 1 if the sentiment is negative, else 0 (for averages) |
| `negative_reason` | string | Complaint category, for negative tweets only. `longlines` becomes `Long Lines` and `Can't Tell` becomes `Unclear` |
| `negativereason_confidence` | double | Confidence of the complaint label |
| `retweet_count` | int | Retweets at collection time |
| `text` | string | Original tweet text |
| `text_clean` | string | Lower-cased, with URLs, @mentions and punctuation removed and whitespace collapsed |
| `word_count` | int | Words in `text_clean` |
| `has_url` | boolean | The tweet contains a link |
| `mention_count` | int | Number of @mentions |
| `hashtags` | array<string> | Hashtags, lower-cased, without `#` |
| `handle_matches_label` | boolean | The tweet mentions an official handle of its labeled airline (soft data-quality check) |
| `user_timezone` | string | Self-reported user time zone (often null) |

## Validation rules

Rows failing a rule go to `quarantine/` with `dq_error` set to the first rule that fails:

| Rule | `dq_error` |
|---|---|
| `tweet_id` present | `missing_tweet_id` |
| `text` non-empty | `empty_text` |
| sentiment is one of the three labels | `invalid_sentiment` |
| airline in the known set | `unknown_airline` |
| confidence within [0, 1] | `confidence_out_of_range` |
| timestamp parses | `unparseable_timestamp` |
