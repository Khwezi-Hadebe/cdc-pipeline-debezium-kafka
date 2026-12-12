-- Repeat buyers whose address changed between orders (SCD2 on the customer dimension).
WITH versions AS (
    SELECT customer_unique_id, zip_code_prefix, city, state,
           lag(zip_code_prefix) OVER w AS previous_zip,
           lag(city) OVER w AS previous_city,
           lag(state) OVER w AS previous_state
    FROM customers_history
    WHERE NOT is_deleted
    WINDOW w AS (PARTITION BY customer_unique_id ORDER BY valid_from, cdc_lsn)
)
SELECT count(DISTINCT customer_unique_id) AS customers,
       count(DISTINCT customer_unique_id) FILTER (WHERE previous_zip IS NOT NULL) AS customers_who_moved,
       count(*) FILTER (WHERE previous_zip IS NOT NULL) AS address_changes,
       count(*) FILTER (WHERE previous_city <> city) AS city_changes,
       count(*) FILTER (WHERE previous_state <> state) AS state_changes
FROM versions;
