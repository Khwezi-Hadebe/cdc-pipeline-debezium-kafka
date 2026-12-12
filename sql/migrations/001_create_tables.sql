-- Version 1 of the shop's operational schema: customers and their orders.
-- REPLICA IDENTITY FULL makes Postgres write the whole old row to the WAL on UPDATE and
-- DELETE, so Debezium's "before" image is complete (by default it holds only the key).

CREATE TABLE customers (
    customer_unique_id text PRIMARY KEY,
    zip_code_prefix    text      NOT NULL,
    city               text      NOT NULL,
    state              char(2)   NOT NULL,
    updated_at         timestamp NOT NULL
);

CREATE TABLE orders (
    order_id              text PRIMARY KEY,
    customer_unique_id    text      NOT NULL REFERENCES customers,
    status                text      NOT NULL,
    purchased_at          timestamp NOT NULL,
    approved_at           timestamp,
    shipped_at            timestamp,
    delivered_at          timestamp,
    estimated_delivery_at timestamp,
    updated_at            timestamp NOT NULL
);

CREATE INDEX orders_customer_idx ON orders (customer_unique_id);

ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;
