-- Point-in-time query: the status of every order as it stood at $as_of.
-- Only possible because the history keeps every version with its validity window.
SELECT status, count(*) AS orders
FROM orders_history
WHERE valid_from < $as_of
  AND (valid_to IS NULL OR valid_to >= $as_of)
  AND NOT is_deleted
GROUP BY status
ORDER BY orders DESC, status;
