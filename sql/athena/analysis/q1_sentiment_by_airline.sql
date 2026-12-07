-- Sentiment mix and negative share per airline
SELECT
  airline,
  COUNT(*)                                                     AS tweets,
  SUM(CASE WHEN airline_sentiment = 'negative' THEN 1 ELSE 0 END) AS negative,
  SUM(CASE WHEN airline_sentiment = 'neutral'  THEN 1 ELSE 0 END) AS neutral,
  SUM(CASE WHEN airline_sentiment = 'positive' THEN 1 ELSE 0 END) AS positive,
  ROUND(100.0 * AVG(is_negative), 1)                           AS negative_pct
FROM tweets_processed
GROUP BY airline
ORDER BY negative_pct DESC;
