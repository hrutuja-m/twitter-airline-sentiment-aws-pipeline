-- Partition-pruned drill-down: one airline, one complaint type, by day
SELECT tweet_date, COUNT(*) AS cancelled_flight_complaints
FROM tweets_processed
WHERE airline_key = 'united'
  AND negative_reason = 'Cancelled Flight'
GROUP BY tweet_date
ORDER BY tweet_date;
