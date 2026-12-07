-- Each airline's #1 complaint and how much of its negative volume it explains
WITH counts AS (
  SELECT airline, negative_reason, COUNT(*) AS n
  FROM tweets_processed
  WHERE airline_sentiment = 'negative' AND negative_reason <> 'Unclear'
  GROUP BY airline, negative_reason
),
ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY airline ORDER BY n DESC) AS rk,
         ROUND(100.0 * n / SUM(n) OVER (PARTITION BY airline), 1) AS share_pct
  FROM counts
)
SELECT airline, negative_reason AS top_complaint, n AS complaints, share_pct
FROM ranked
WHERE rk = 1
ORDER BY complaints DESC;
