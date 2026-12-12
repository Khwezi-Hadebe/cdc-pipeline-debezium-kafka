# Change data capture: Postgres to Delta Lake with SCD Type 2 history

I built a change data capture (CDC) pipeline that streams every insert, update and delete
from a Postgres database through Debezium and Kafka into Delta Lake tables, keeping the
full history of each row as a slowly changing dimension (SCD Type 2). Halfway through,
the source database gains a new column, and the pipeline absorbs it without breaking any
downstream query or rewriting any history. Everything runs locally with Docker Compose and
one `make demo`.

![Point-in-time history across the schema change](docs/images/open_orders.png)

## Why this matters

Most analytics teams I have seen get operational data as a nightly full extract: dump the
table, overwrite yesterday's copy. That is simple, but it throws history away. If an
order was "shipped" on Tuesday and "delivered" on Friday, the warehouse only ever sees
Friday. You cannot ask how long orders sat in each state, what a customer's address was
when they ordered, or what a report would have said last month.

That matters in South Africa in a few specific ways:

- **Audit and disputes.** POPIA, the National Credit Act and FAIS all expect a business to
  show what it knew about a customer and when. A history table answers "what did this
  record look like on 1 April?" with one query.
- **Unreliable batch windows.** A nightly job that runs into load-shedding or a network
  drop has to start again from the top. A CDC consumer keeps its place in the log and
  resumes where it stopped, and this one is safe to replay (see below).
- **Expensive bandwidth.** Shipping only the rows that changed, instead of whole tables
  every night, moves far less data to the cloud.
- **Schemas change.** Application teams add columns all the time. A pipeline that breaks,
  or silently drops the new field, every time the app ships is a pipeline nobody trusts.

I couldn't find a public South African dataset with row-level change history, so I replay
a real e-commerce dataset into Postgres (details below). The pattern carries over directly
to a retailer's orders table or a lender's accounts table.

## Architecture

```mermaid
flowchart LR
    subgraph Source["Source (Docker)"]
        CSV[Olist CSVs] -->|cdc replay| PG[(Postgres 17<br/>shop database)]
    end
    subgraph Capture["Capture (Docker)"]
        PG -->|logical replication<br/>pgoutput| DBZ[Debezium 3.7<br/>on Kafka Connect]
        DBZ -->|one topic per table| K[(Kafka 4.3<br/>KRaft)]
    end
    subgraph Sink["Sink (Python on the host)"]
        K -->|batches, manual offset commits| C[cdc consume]
        C -->|one MERGE per batch| D[(Delta Lake<br/>orders_history<br/>customers_history)]
    end
    subgraph Downstream
        D --> Q[DuckDB SQL<br/>cdc query / history]
        D --> CH[cdc check<br/>invariants, contracts, baseline]
    end
```

### Project layout

```
connect/shop-postgres.json     Debezium connector config (credentials are placeholders)
docker-compose.yml             Postgres, Kafka, Kafka Connect
sql/migrations/                source schema v1 and the v2 schema change
sql/downstream/                the downstream queries
src/cdc_pipeline/
  config.py                    settings from .env
  cli.py                       `cdc` command line
  connect.py                   registers the connector over the Connect REST API
  source/                      Olist download, replay builder, Postgres writes
  cdc/                         Debezium event parsing, SCD2 logic, Delta sink, Kafka loop
  downstream/                  DuckDB over Delta, queries, checks, chart colours
scripts/report.py              README tables and charts
tests/                         unit tests, plus Postgres tests against a local database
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
| Downstream | DuckDB SQL over the Delta tables, matplotlib for the README charts |
| Tooling | uv, ruff, mypy (strict), pytest, Make, Docker Compose |

## Running it locally

You need Docker Desktop (the three containers use about 2 GB of memory between them) and
[uv](https://docs.astral.sh/uv/). No accounts or cloud credentials are needed.

```bash
make setup   # Python 3.12 virtual environment and a .env copied from .env.example
make test    # 54 tests, no Docker needed
make reset   # only if you ran it before: delete containers, Postgres volume, Delta tables
make demo    # the whole story from scratch, about 10 minutes
make report  # refresh docs/results/query_results.md and the charts in docs/images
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
`uv run cdc history orders <order_id>`, which prints something like:

```
valid_from        valid_to          cdc_op  status     approved_at       shipped_at        delivered_at      review_score
2017-05-03 15:49  2017-05-05 02:25  c       created
2017-05-05 02:25  2017-05-05 13:22  u       approved   2017-05-05 02:25
2017-05-05 13:22  2017-05-29 02:50  u       shipped    2017-05-05 02:25  2017-05-05 13:22
2017-05-29 02:50  2017-06-09 09:36  u       shipped    2017-05-05 02:25  2017-05-05 13:22                    1
2017-06-09 09:36                    u       delivered  2017-05-05 02:25  2017-05-05 13:22  2017-06-09 09:36  1
```

That order took 37 days to arrive against an estimate of 21, and the customer left a
1-star review eleven days before it did.

### Databases and services

| Name | Where | What it is for |
| --- | --- | --- |
| `postgres` container | `localhost:5433`, database `shop`, user `shop` | The source database Debezium reads from |
| `kafka` container | `localhost:9092` | Change event topics |
| `connect` container | `http://localhost:8083` | Kafka Connect REST API running the Debezium connector |
| `cdc_pipeline_debezium_kafka_test` | your local Postgres on 5432 | Throwaway database for `tests/test_postgres.py` (skipped if missing; create it with `createdb cdc_pipeline_debezium_kafka_test`) |

## Results

From one clean `make demo` run on my laptop (8-core Intel Mac, Docker Desktop with 8 GB of memory),
replaying January to June 2017. All tables: `docs/results/query_results.md`.

### The pipeline

| | Phase 1 (Jan to Mar, schema v1) | Phase 2 (Apr to Jun, schema v2) |
| --- | --- | --- |
| Writes replayed into Postgres | 24,720 | 55,067 |
| No-op writes skipped at the source | 109 | 288 |
| Change events consumed | 24,720 | 55,067 |
| Versions written to Delta | 24,720 | 55,067 |
| Events skipped as duplicates | 0 | 0 |

- 14,611 orders end up with 65,534 versions (4.5 on average, at most 6), and 14,241
  customers with 14,253 versions.
- Every event became exactly one version; `cdc check` passed every invariant and contract
  before and after the schema change.
- `review_score` arrived in the first batch after the migration; the consumer printed
  `new columns: review_score` and carried on. 9,410 versions carry a score.
- The status counts as of 1 April 2017 were identical before and after three more months
  of data and the schema change.
- The whole demo takes about 10 minutes. Most of that is the replay itself, which writes
  row by row on purpose so Debezium sees realistic small transactions. In a separate run
  with the consumer streaming alongside the replay, it kept up with 55,000 changes in 72
  batches.

### What the history shows

Three questions a nightly snapshot could not answer, because they need the versions
in between:

![Time in each status](docs/images/status_durations.png)

**Orders spend most of their life with the courier.** Median time from approval to
carrier pickup is 41 hours; from pickup to the customer it is 172 hours (about a week),
and one in ten shipped orders took longer than about 380 hours (16 days).

![Review score by order status at review time](docs/images/reviews_by_status.png)

**Customers who review before their parcel arrives are unhappy.** 419 reviews were left
while the order was still "shipped". They average 2.15 out of 5, and two thirds are a 1
or a 2. Reviews left after delivery average 4.24. The current row says "delivered" for
almost all of these orders; only the history shows the customer reviewed while waiting.
The current-state view tells a similar story: late deliveries average 2.45 against 4.25
for on-time ones.

**Few repeat buyers move.** 12 of the 14,241 customers changed address between orders in
these six months (7 changed city, 3 changed state). Small, but it is exactly the case an
SCD2 customer dimension exists for: each order can be joined to the address that was
valid when it was placed.

### Honest limitations

- Olist is Brazilian. I treat its local timestamps as UTC labels; the durations are right,
  the clock times are not South African.
- Olist does not record when an order became canceled, unavailable, invoiced or
  processing; I place those one hour after the last known step.
- About 1,400 orders have steps out of order in the source data; I clamp the write times.
- The chart of open orders falls at the end of June partly because deliveries after
  1 July are not replayed (right-censoring), not because the backlog cleared.
- This is a single-broker, single-consumer setup. The consumer reads a full table's
  current rows to deduplicate, and every merge rewrites the table's file, which is fine
  at 65,000 rows and would need partitioning and compaction at production size.

## Next steps

- Partition the history tables (for example by month of `valid_from`) and run
  `optimize` and `vacuum` on a schedule; at the moment every merge rewrites one file and
  old files are kept for time travel.
- Handle POPIA erasure requests properly: a delete in the source closes the row's history
  but keeps earlier versions, so personal fields need a separate, audited purge.
- Add a dead-letter topic for events that fail to parse, instead of stopping the consumer.
- Use the Avro converter with a schema registry instead of JSON with inline schemas, to
  cut message size and make compatibility rules explicit.
- Deploy the same flow on a managed stack (Amazon MSK or Confluent Cloud, and Delta on
  S3 or Snowflake) once there is a reason to pay for it.
