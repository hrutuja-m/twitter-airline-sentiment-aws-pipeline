-- Daily volume and negative share (partition column tweet_date drives pruning).
-- Days with fewer than 100 tweets (the dataset's partial first day) are excluded.
SELECT
  tweet_date,
  COUNT(*)                             AS tweets,
  ROUND(100.0 * AVG(is_negative), 1)   AS negative_pct
FROM tweets_processed
GROUP BY tweet_date
HAVING COUNT(*) >= 100
ORDER BY tweet_date;
