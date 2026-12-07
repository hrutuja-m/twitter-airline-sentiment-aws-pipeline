-- Query-ready table written by the Glue job. Partition projection means new
-- dates are queryable immediately, with no crawler or MSCK REPAIR needed.
CREATE EXTERNAL TABLE IF NOT EXISTS airline_sentiment.tweets_processed (
  tweet_id                      bigint,
  created_at                    timestamp,
  tweet_hour                    int,
  airline                       string,
  airline_sentiment             string,
  airline_sentiment_confidence  double,
  is_negative                   int,
  negative_reason               string,
  negativereason_confidence     double,
  retweet_count                 int,
  text                          string,
  text_clean                    string,
  word_count                    int,
  has_url                       boolean,
  mention_count                 int,
  hashtags                      array<string>,
  handle_matches_label          boolean,
  user_timezone                 string
)
PARTITIONED BY (tweet_date string, airline_key string)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/processed/tweets/'
TBLPROPERTIES (
  'parquet.compression'               = 'SNAPPY',
  'projection.enabled'                = 'true',
  'projection.tweet_date.type'        = 'date',
  'projection.tweet_date.format'      = 'yyyy-MM-dd',
  'projection.tweet_date.range'       = '2015-02-01,NOW',
  'projection.airline_key.type'       = 'enum',
  'projection.airline_key.values'     = 'american,delta,southwest,united,us_airways,virgin_america',
  'storage.location.template'         = 's3://${BUCKET}/processed/tweets/tweet_date=${tweet_date}/airline_key=${airline_key}/'
);
