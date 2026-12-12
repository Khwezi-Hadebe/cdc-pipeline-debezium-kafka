# CDC pipeline: common commands. Run `make help` for the list.

CDC    := uv run cdc
PY_SRC := src tests scripts

# The replay is split at the schema change: phase 1 runs on schema v1, phase 2 on v2.
REPLAY_SPLIT := 2017-04-01
REPLAY_END   := 2017-07-01

.PHONY: help setup test lint format up down ps reset download migrate replay-1 connector \
        consume stream check baseline schema-change replay-2 check-baseline demo report clean

help:  ## Show this help
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

setup:  ## Install Python 3.12 dependencies with uv and create .env
	uv sync --python 3.12
	@test -f .env || cp .env.example .env

test:  ## Run the tests (no Docker needed)
	uv run pytest

lint:  ## Check lint rules, formatting and types
	uv run ruff check $(PY_SRC)
	uv run ruff format --check $(PY_SRC)
	uv run mypy

format:  ## Auto-format the code
	uv run ruff check --fix $(PY_SRC)
	uv run ruff format $(PY_SRC)

up:  ## Start Postgres, Kafka and Debezium Connect, and wait until healthy
	docker compose up -d --wait

down:  ## Stop the containers (keeps the Postgres volume)
	docker compose down

ps:  ## Show container status
	docker compose ps

reset:  ## Delete everything the demo created: containers, Postgres volume, Delta tables
	docker compose down -v
	rm -rf data/lake

download:  ## Download the Olist CSVs into data/raw (checksums verified)
	$(CDC) download

migrate:  ## Create the source tables (schema v1)
	$(CDC) migrate --target 1

replay-1:  ## Replay Olist orders from Jan to Mar 2017 into Postgres
	$(CDC) replay --end $(REPLAY_SPLIT)

connector:  ## Register the Debezium Postgres connector with Kafka Connect
	$(CDC) register-connector

consume:  ## Write Kafka changes to the Delta SCD2 tables; stops after 30 s without messages
	$(CDC) consume --idle-timeout 30

stream:  ## Same as consume, but keeps running until Ctrl-C
	$(CDC) consume

check:  ## Check SCD2 invariants and that every downstream query keeps its columns
	$(CDC) check

baseline:  ## Save the status counts as of the schema change date, to compare later
	$(CDC) baseline

schema-change:  ## Apply migration 002: add orders.review_score in the source database
	$(CDC) migrate

replay-2:  ## Replay Apr to Jun 2017, now with review scores (needs schema-change first)
	$(CDC) replay --start $(REPLAY_SPLIT) --end $(REPLAY_END)

check-baseline:  ## check, plus: history before the schema change is unchanged
	$(CDC) check --baseline docs/results/baseline_before_schema_change.json

demo:  ## The whole story from scratch: phase 1, schema change, phase 2, checks (about 10 min)
	$(MAKE) up download migrate connector replay-1 consume check baseline
	$(MAKE) schema-change replay-2
	$(MAKE) consume check-baseline

report:  ## Write docs/results/query_results.md and the README charts from the Delta history
	uv run python scripts/report.py

clean:  ## Remove caches (keeps downloaded data)
	rm -rf .pytest_cache .ruff_cache .mypy_cache
