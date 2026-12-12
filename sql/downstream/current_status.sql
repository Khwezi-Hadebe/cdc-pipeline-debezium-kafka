-- How many orders are in each status right now (current, non-deleted versions).
SELECT status, count(*) AS orders
FROM orders_history
WHERE is_current AND NOT is_deleted
GROUP BY status
ORDER BY orders DESC, status;
