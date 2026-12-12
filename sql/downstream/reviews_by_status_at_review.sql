-- Needs schema v2 (review_score). What state was the order in when the customer first
-- left a review? Only the history can answer this: the current row says "delivered"
-- for almost every order, but the version that first carries the score says when.
WITH first_review AS (
    SELECT order_id, review_score, status AS status_at_review,
           row_number() OVER (PARTITION BY order_id ORDER BY valid_from, cdc_lsn) AS n
    FROM orders_history
    WHERE review_score IS NOT NULL
)
SELECT status_at_review,
       count(*) AS reviews,
       round(avg(review_score), 2) AS avg_score,
       round(100 * avg(CASE WHEN review_score <= 2 THEN 1 ELSE 0 END), 1) AS pct_low_scores
FROM first_review
WHERE n = 1
GROUP BY status_at_review
ORDER BY reviews DESC;
