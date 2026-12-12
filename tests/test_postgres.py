"""Source database access, run against a throwaway local database.

Uses TEST_PG_CONNINFO (default: the local `cdc_pipeline_debezium_kafka_test` database)
and is skipped when that database cannot be reached.
"""

import os
from collections.abc import Iterator
from datetime import datetime

import psycopg
import pytest

from cdc_pipeline.cli import MIGRATIONS_DIR
from cdc_pipeline.source import postgres
from cdc_pipeline.source.replay import Change

CONNINFO = os.environ.get("TEST_PG_CONNINFO", "dbname=cdc_pipeline_debezium_kafka_test")
T0 = datetime(2017, 1, 2, 10)


@pytest.fixture
def conn() -> Iterator[psycopg.Connection]:
    try:
        connection = psycopg.connect(CONNINFO, connect_timeout=3)
    except psycopg.OperationalError as error:
        pytest.skip(f"test database not reachable: {error}")
    connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    connection.commit()
    with connection:
        yield connection


def customer(city: str, at: datetime = T0) -> Change:
    values = {"zip_code_prefix": "01310", "city": city, "state": "SP"}
    return Change(at, "customers", "p1", values, upsert=True)


def test_migrate_applies_in_order_and_respects_target(conn: psycopg.Connection) -> None:
    assert postgres.migrate(conn, MIGRATIONS_DIR, target=1) == ["001_create_tables"]
    assert not postgres.has_column(conn, "orders", "review_score")

    assert postgres.migrate(conn, MIGRATIONS_DIR) == ["002_add_review_score"]
    assert postgres.has_column(conn, "orders", "review_score")
    assert postgres.migrate(conn, MIGRATIONS_DIR) == []


def test_upsert_writes_only_real_changes(conn: psycopg.Connection) -> None:
    postgres.migrate(conn, MIGRATIONS_DIR)

    stats = postgres.apply_changes(
        conn,
        [customer("sao paulo"), customer("sao paulo"), customer("campinas", datetime(2017, 3, 1))],
    )

    assert (stats.written, stats.unchanged) == (2, 1)
    row = conn.execute("SELECT city, updated_at FROM customers").fetchone()
    assert row == ("campinas", datetime(2017, 3, 1))


def test_update_sets_columns_and_skips_no_ops(conn: psycopg.Connection) -> None:
    postgres.migrate(conn, MIGRATIONS_DIR)
    insert = Change(
        T0,
        "orders",
        "o1",
        {"customer_unique_id": "p1", "status": "created", "purchased_at": T0},
        upsert=True,
    )
    approve = Change(
        datetime(2017, 1, 2, 11), "orders", "o1", {"status": "approved", "approved_at": T0}, False
    )

    stats = postgres.apply_changes(conn, [customer("sao paulo"), insert, approve, approve])

    assert (stats.written, stats.unchanged) == (3, 1)
    assert conn.execute("SELECT status FROM orders").fetchone() == ("approved",)
