-- Needs schema v2 (review_score). Review scores for orders delivered on time, late, or
-- not delivered, from the current version of each order.
SELECT CASE
           WHEN delivered_at IS NULL THEN 'not delivered'
           WHEN delivered_at <= estimated_delivery_at + INTERVAL 1 DAY THEN 'on time'
           ELSE 'late'
       END AS delivery,
       count(*) AS reviews,
       round(avg(review_score), 2) AS avg_score,
       round(100 * avg(CASE WHEN review_score <= 2 THEN 1 ELSE 0 END), 1) AS pct_low_scores
FROM orders_history
WHERE is_current AND NOT is_deleted AND review_score IS NOT NULL
GROUP BY delivery
ORDER BY reviews DESC;
