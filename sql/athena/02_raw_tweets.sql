-- Raw landing table over the original CSV (kept for lineage and for the
-- CSV-vs-Parquet comparison). OpenCSVSerde handles quoted, multi-line text.
CREATE EXTERNAL TABLE IF NOT EXISTS airline_sentiment.raw_tweets (
  tweet_id                      string,
  airline_sentiment             string,
  airline_sentiment_confidence  string,
  negativereason                string,
  negativereason_confidence     string,
  airline                       string,
  airline_sentiment_gold        string,
  name                          string,
  negativereason_gold           string,
  retweet_count                 string,
  text                          string,
  tweet_coord                   string,
  tweet_created                 string,
  tweet_location                string,
  user_timezone                 string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"', 'escapeChar' = '\\')
LOCATION 's3://${BUCKET}/raw/tweets/'
TBLPROPERTIES ('skip.header.line.count' = '1');
