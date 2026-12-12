-- How long orders spend in each status.
-- A review score update creates a new version without changing the status, so versions
-- are first collapsed into "spells" of the same status (gaps and islands).
WITH versions AS (
    SELECT order_id, status, valid_from,
           lag(status) OVER (PARTITION BY order_id ORDER BY valid_from, cdc_lsn) AS previous_status
    FROM orders_history
    WHERE NOT is_deleted
),
spells AS (
    SELECT order_id, status, valid_from AS entered_at,
           lead(valid_from) OVER (PARTITION BY order_id ORDER BY valid_from) AS left_at
    FROM versions
    WHERE previous_status IS DISTINCT FROM status
)
SELECT status,
       count(*) AS spells,
       round(median(epoch(left_at - entered_at)) / 3600, 1) AS median_hours,
       round(quantile_cont(epoch(left_at - entered_at), 0.9) / 3600, 1) AS p90_hours
FROM spells
WHERE left_at IS NOT NULL
GROUP BY status
ORDER BY median_hours;
