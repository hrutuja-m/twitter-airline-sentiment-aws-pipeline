# QuickSight dashboard setup

After `scripts/deploy_aws.sh` finishes:

1. **Grant access.** In QuickSight, go to *Manage QuickSight → Security & permissions → AWS resources*. Enable **Amazon Athena** and tick the data-lake bucket (`airline-sentiment-<account>-<region>`).
2. **Create the dataset.** Choose *Datasets → New dataset → Athena*, use the workgroup `airline-sentiment-wg`, database `airline_sentiment` and table `tweets_processed`. Pick **SPICE** (the data fits easily in the free capacity).
3. **Add calculated fields.**
   - `Negative %` = `avg({is_negative}) * 100`
   - `Label check` = `ifelse({handle_matches_label}, 'OK', 'Handle mismatch')`
4. **Build the visuals.** These mirror the SQL in `sql/athena/analysis/`.

| Visual | Type | Fields |
|---|---|---|
| Sentiment mix by airline | 100% stacked horizontal bar | Y: `airline`, value: count, group/color: `airline_sentiment` |
| Top complaint categories | Horizontal bar | Y: `negative_reason`, value: count. Filter: `airline_sentiment = negative` |
| Daily volume and negative share | Combo (bar + line) | X: `tweet_date`. Bars: count. Line: `Negative %` |
| Complaint heat map | Heat map | Rows: `airline`, columns: `negative_reason`, value: count |
| KPI tiles | KPI | Total tweets, `Negative %`, top complaint |

5. **Add filter controls** for `airline`, `tweet_date` (date range) and `Label check`. That last one lets viewers exclude the mislabeled "Delta" rows.

The static charts in `reports/figures/` are produced by the same queries, run locally with `make analysis`.
