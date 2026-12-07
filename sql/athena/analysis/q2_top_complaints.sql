-- Top complaint categories across all airlines (negative tweets only)
SELECT
  negative_reason,
  COUNT(*)                                                         AS complaints,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1)               AS share_pct
FROM tweets_processed
WHERE airline_sentiment = 'negative'
GROUP BY negative_reason
ORDER BY complaints DESC;
