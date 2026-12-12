# Next steps (things to do by hand)

Everything in this project runs locally with Docker and uv. No accounts, cloud resources
or credentials are needed, and nothing was deployed.

## What was run and verified

- `make test`: 54 tests pass (the 3 Postgres tests use a local database called
  `cdc_pipeline_debezium_kafka_test`; they are skipped if it does not exist).
- `make lint`: ruff, ruff format and mypy (strict) are clean.
- `make reset && make demo` ran end to end from an empty Docker volume in about 10.5
  minutes. Every check passed before and after the schema change, including the baseline
  comparison.
- `make report` produced `docs/results/query_results.md` and the three charts in
  `docs/images/` from that run.
- The consumer was also run live alongside a replay (55,000 changes, 72 batches) and
  after a crash mid-run, which confirmed it resumes without duplicating history.

## Before pushing

1. Push the five commits one at a time, in order.
2. Check the Mermaid diagram and the three charts render on the GitHub README page.

## To run it yourself

1. Start Docker Desktop.
2. `make setup`, then `make test`.
3. Optional: `createdb cdc_pipeline_debezium_kafka_test` so the three Postgres tests run
   instead of being skipped.
4. `make reset` (only needed if the stack was used before), then `make demo`.
5. `make report` to refresh the results and charts with your own run.

The images pulled are `postgres:17.12-alpine`, `apache/kafka:4.3.2` and
`quay.io/debezium/connect:3.7.1.Final` (about 1.5 GB in total on first run).

## Screenshots worth adding (save in docs/screenshots/)

- `make demo` output around the schema change: the batch line ending in
  `new columns: review_score`, and the final `cdc check --baseline` with every line passing.
- `uv run cdc history orders 1dd7e8d1a469f3ce26f8c5c93ce9e636` (the order in the README).
- Docker Desktop showing the three healthy containers.
- Optional: `curl -s localhost:8083/connectors/shop-postgres/status` showing the connector
  and its task as RUNNING.

## Not verified or not done

- Only tested on macOS (Intel) with Docker Desktop. Linux should work the same; Windows
  would need WSL for `make`.
- No load or soak testing: the largest run was the six-month replay (about 80,000 changes).
- Deletes are handled and unit-tested, but the Olist replay has no deletes, so they were
  not exercised against the live connector.
- There is no automated end-to-end test in `make test`; the end-to-end proof is
  `make demo` plus `cdc check`. A CI job with Docker could run it.
- The "Why this matters" section mentions POPIA, the National Credit Act and FAIS record
  keeping in general terms. Read it over and adjust it to your own experience before
  using it in an interview.
