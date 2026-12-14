SELECT
    count(*) AS rows_checked,
    round(percentile_cont(0.50) WITHIN GROUP (
        ORDER BY extract(epoch FROM _ingested_at - _source_ts))::numeric, 2) AS p50_seconds,
    round(percentile_cont(0.95) WITHIN GROUP (
        ORDER BY extract(epoch FROM _ingested_at - _source_ts))::numeric, 2) AS p95_seconds,
    round(max(extract(epoch FROM _ingested_at - _source_ts))::numeric, 2)    AS max_seconds
FROM staging.order_items
WHERE _ingested_at > now() - interval '10 minutes';