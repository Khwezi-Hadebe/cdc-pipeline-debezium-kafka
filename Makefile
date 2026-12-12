# CDC pipeline: common commands. Run `make help` for the list.

CDC    := uv run cdc
PY_SRC := src tests

.PHONY: help setup test lint format up down ps clean

help:  ## Show this help
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

setup:  ## Install Python 3.12 dependencies with uv and create .env
	uv sync --python 3.12
	@test -f .env || cp .env.example .env

test:  ## Run the unit tests (no Docker needed)
	uv run pytest -m "not integration"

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

clean:  ## Remove caches (keeps downloaded data)
	rm -rf .pytest_cache .ruff_cache .mypy_cache
