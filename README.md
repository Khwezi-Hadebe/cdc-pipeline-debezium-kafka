# Change data capture: Postgres to Delta Lake with SCD Type 2 history

I am building a change data capture (CDC) pipeline that streams every insert, update and
delete from a Postgres database through Debezium and Kafka into Delta Lake tables, keeping
the full history of each row (slowly changing dimension Type 2). The last part of the
project shows a schema change in the source database flowing through without breaking
anything downstream.

> Status: work in progress. The pipeline, the downstream queries and the scripted schema
> change demo all work end to end (`make demo`). Results and final write-up come next.

## Why this matters

To do.

## Architecture

```mermaid
flowchart LR
    CSV[Olist CSVs] -->|cdc replay| PG[(Postgres<br/>source database)]
    PG -->|write-ahead log| DBZ[Debezium<br/>Kafka Connect]
    DBZ --> K[(Kafka topics)]
    K --> C[Python consumer]
    C --> D[(Delta Lake<br/>SCD2 tables)]
```

### The data and the replay

I use the public [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
e-commerce dataset (Brazil, 2016 to 2018), downloaded from a GitHub mirror so no Kaggle
login is needed, with SHA-256 checksums pinned. Olist ships each order as one row with a
timestamp per step. A real shop database would have seen those steps as separate writes,
so `cdc replay` rebuilds that sequence and writes it to Postgres in time order:

| Olist field | Write to the source database |
| --- | --- |
| `order_purchase_timestamp` | upsert the customer's address, insert the order with status `created` |
| `order_approved_at` | update status to `approved` |
| `order_delivered_carrier_date` | update status to `shipped` |
| `order_delivered_customer_date` | update status to `delivered` |
| final `order_status` not explained by the steps (canceled, unavailable, invoiced, processing) | update status one hour after the last known step (Olist does not record when) |
| `review_answer_timestamp` (only after schema v2) | set `review_score` |

Customers are keyed by `customer_unique_id`, the person. When a repeat buyer orders from a
new address, the upsert becomes an update, which is exactly the kind of change SCD Type 2
history is for. Writes that would not change anything are skipped with
`IS DISTINCT FROM`, so Debezium only sees real changes.

About 1,400 Olist orders have steps logged out of order (for example a carrier pickup
before the payment approval). I keep the source values but clamp the time of each write
so an order's status never moves backwards.

### Source schema

`sql/migrations/001_create_tables.sql` creates `customers` and `orders`, both with
`REPLICA IDENTITY FULL` so updates and deletes carry the full old row.
`sql/migrations/002_add_review_score.sql` is the schema change for later: a nullable
`review_score` column on `orders`.

### Capture: Debezium

`connect/shop-postgres.json` configures the Debezium Postgres connector: the `pgoutput`
plugin (built into Postgres, no extension needed), a filtered publication on the two
tables, and the JSON converter with schemas switched on. One topic per table:
`shop.public.customers` and `shop.public.orders`, keyed by primary key, so every change to
one row lands on the same partition in order. Credentials are `${...}` placeholders filled
in from `.env` when `cdc register-connector` calls the Connect REST API.

### History: the SCD Type 2 consumer

`cdc consume` reads both topics in batches of up to 5,000 messages and keeps one Delta
table per source table (`data/lake/orders_history`, `data/lake/customers_history`). Every
source column is kept, plus:

| Column | Meaning |
| --- | --- |
| `valid_from` | when this version became true: the row's `updated_at`, or the commit time for a delete |
| `valid_to` | when the next version replaced it (NULL for the current one) |
| `is_current` | exactly one version per key is current |
| `is_deleted` | the row was deleted in the source; this is its final version |
| `cdc_op` | Debezium operation: `r` snapshot, `c` insert, `u` update, `d` delete |
| `cdc_lsn` | Postgres log sequence number of the change |
| `cdc_committed_at` | when the source transaction committed |

A few decisions worth explaining:

- **One merge per batch.** Each batch becomes a single Delta `MERGE` that ends the old
  current versions and inserts the new ones in one commit (the classic "staged union"
  trick: close rows carry the key in `_merge_key`, new versions carry NULL). A reader never
  sees a key with two current versions or none.
- **Business time, not arrival time.** `valid_from` comes from the row's `updated_at`, so
  history reflects when things happened in the shop, even if events arrive late.
- **Safe to replay.** Offsets are committed to Kafka only after the Delta commit. If the
  consumer dies in between, Kafka redelivers the batch and the sink drops every event
  whose LSN is not newer than the key's current version. I hit this for real while
  building: a crash after the first batch, and the restart carried on without duplicates.
- **Types come from Debezium's schema.** Timestamps arrive as microseconds since the
  epoch with a semantic type name (`io.debezium.time.MicroTimestamp`); the consumer maps
  these to proper Arrow types instead of guessing. Unknown types stop the consumer with a
  clear error rather than being stored as strings.
- **Schema changes.** A new source column is added to the Delta table by the merge itself
  (`merge_schema=True`), and earlier versions read it as NULL. A column that changes type
  stops the consumer before anything is committed, because that needs a planned migration.

### Downstream: SQL over the history

The SQL in `sql/downstream/` reads the Delta tables through DuckDB (`cdc query <name>`):

| Query | Question |
| --- | --- |
| `current_status` | How many orders are in each status now? |
| `status_as_of` | How many were in each status at a given moment? (point in time) |
| `status_durations` | How long do orders spend in each status? (gaps and islands over versions) |
| `customer_moves` | How many repeat buyers changed address between orders? |
| `reviews_by_status_at_review` | What state was the order in when the customer reviewed it? (schema v2) |
| `reviews_by_punctuality` | How do on-time and late deliveries score? (schema v2) |

`cdc history orders <order_id>` prints one row's versions, showing only the columns that
changed, which reads like a changelog.

### The schema change

Halfway through the replay (1 April 2017) the shop "deploys" migration 002, which adds a
nullable `review_score` column to `orders`, and from then on the replay writes review
scores. Nothing else is told about it:

1. Debezium notices the new column from the next change on `orders` and includes it in
   the event schema.
2. The consumer's merge adds `review_score` to the Delta table in the same commit as the
   first versions that carry it. Older versions read it as NULL.
3. The four existing downstream queries name their columns explicitly, so their output
   does not change. The two new review queries declare that they need
   `orders_history.review_score` and are skipped until it exists.

`cdc check` proves this with three kinds of check:

- **SCD2 invariants**: exactly one current version per key, and each version's `valid_to`
  equals the next version's `valid_from` (no gaps or overlaps).
- **Query contracts**: each query runs and returns exactly its declared columns.
- **Baseline**: before the change, `cdc baseline` saves the status counts as of 1 April.
  After the change and three more months of data, the same point-in-time query must
  return exactly the same answer, which shows the history that already existed was not
  rewritten.

## Tech stack

| Layer | Tool |
| --- | --- |
| Source database | PostgreSQL 17 in Docker, logical replication (`wal_level=logical`) |
| Change capture | Debezium 3.7 Postgres connector on Kafka Connect |
| Message broker | Apache Kafka 4.3, single broker in KRaft mode |
| Consumer and history | Python 3.12, confluent-kafka, delta-rs (`deltalake`), PyArrow |
| Tooling | uv, ruff, mypy, pytest, Make, Docker Compose |

## Running it locally

You need Docker Desktop (about 3 GB of free memory for the three containers) and
[uv](https://docs.astral.sh/uv/).

```bash
make setup   # Python 3.12 virtual environment and a .env copied from .env.example
make test    # unit tests (no Docker needed)
make demo    # the whole story from scratch, about 10 minutes
```

`make demo` runs these steps, which you can also run one at a time:

```bash
make up             # Postgres, Kafka and Debezium Connect in Docker, wait until healthy
make download       # Olist CSVs into data/raw (about 60 MB, checksums verified)
make migrate        # create the source tables (schema v1)
make connector      # register the Debezium connector
make replay-1       # replay January to March 2017: about 25,000 writes
make consume        # write the changes to data/lake as SCD2 Delta tables, stop when idle
make check          # SCD2 invariants and query contracts
make baseline       # save the status counts as of 1 April 2017
make schema-change  # migration 002: add orders.review_score
make replay-2       # replay April to June 2017, now with review scores: about 55,000 writes
make consume
make check-baseline # all checks again, plus the baseline comparison
```

To watch changes arrive live instead, run `make stream` in a second terminal before a
replay. Then try `uv run cdc query`, `uv run cdc query status_durations` or
`uv run cdc history orders <order_id>`. `make reset` deletes the containers, the Postgres
volume and the Delta tables.

### Databases and services

| Name | Where | What it is for |
| --- | --- | --- |
| `postgres` container | `localhost:5433`, database `shop`, user `shop` | The source database Debezium reads from |
| `kafka` container | `localhost:9092` | Change event topics |
| `connect` container | `http://localhost:8083` | Kafka Connect REST API running the Debezium connector |
| `cdc_pipeline_debezium_kafka_test` | your local Postgres on 5432 | Throwaway database for `tests/test_postgres.py` (skipped if missing; create it with `createdb cdc_pipeline_debezium_kafka_test`) |

## Results

To do.

## Next steps

To do.
