-- Version 2: the shop starts storing the customer's review score on the order.
-- An additive, nullable column: existing rows keep working and old readers ignore it.
-- This is the schema change the pipeline has to absorb without breaking anything.

ALTER TABLE orders ADD COLUMN review_score smallint
    CHECK (review_score BETWEEN 1 AND 5);
