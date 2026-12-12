"""Downstream queries and checks over a small lake written by the real Delta sink.

The story in the fixture: two customers, one of whom moves; order o1 goes through the
whole lifecycle; order o2 is canceled. Then the schema change adds `review_score`.
"""

from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from cdc_pipeline.cdc.delta_sink import DeltaSink
from cdc_pipeline.downstream import checks, queries
from cdc_pipeline.downstream.lake import LakeNotFoundError, open_lake
from tests.debezium import CUSTOMER_COLUMNS, FULL_ORDER_COLUMNS, REVIEW_COLUMN, event

T1, T2, T3, T4, T5 = (datetime(2017, 1, day, 12) for day in (2, 3, 5, 9, 10))
SPLIT = datetime(2017, 1, 6)


def order(op: str, lsn: int, **row: Any) -> Any:
    return event("orders", op, row, lsn, FULL_ORDER_COLUMNS)


def customer(op: str, lsn: int, **row: Any) -> Any:
    return event("customers", op, row, lsn, CUSTOMER_COLUMNS)


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    """Schema v1 history up to SPLIT, plus o1's delivery after it."""
    sink = DeltaSink(tmp_path)
    base = {"customer_unique_id": "p1", "purchased_at": T1, "estimated_delivery_at": T5}
    sink.write(
        "customers",
        [
            customer("c", 1, customer_unique_id="p1", zip_code_prefix="01310", city="sao paulo",
                     state="SP", updated_at=T1),
            customer("c", 2, customer_unique_id="p2", zip_code_prefix="20040", city="rio",
                     state="RJ", updated_at=T2),
            customer("u", 9, customer_unique_id="p1", zip_code_prefix="13010", city="campinas",
                     state="SP", updated_at=T3),
        ],
    )  # fmt: skip
    sink.write(
        "orders",
        [
            order("c", 3, order_id="o1", status="created", updated_at=T1, **base),
            order("u", 4, order_id="o1", status="approved", approved_at=T2, updated_at=T2, **base),
            order("c", 5, order_id="o2", status="created", updated_at=T2, **base),
            order("u", 6, order_id="o2", status="canceled", updated_at=T3, **base),
            order("u", 7, order_id="o1", status="shipped", approved_at=T2, shipped_at=T3,
                  updated_at=T3, **base),
        ],
    )  # fmt: skip
    sink.write(
        "orders",
        [
            order("u", 8, order_id="o1", status="delivered", approved_at=T2, shipped_at=T3,
                  delivered_at=T4, updated_at=T4, **base),
        ],
    )  # fmt: skip
    return tmp_path


def add_review(lake: Path) -> None:
    """The schema change: the next order event carries the new review_score column."""
    columns = [*FULL_ORDER_COLUMNS, REVIEW_COLUMN]
    row = {"order_id": "o1", "customer_unique_id": "p1", "status": "delivered",
           "purchased_at": T1, "approved_at": T2, "shipped_at": T3, "delivered_at": T4,
           "estimated_delivery_at": T5, "updated_at": T5, "review_score": 5}  # fmt: skip
    DeltaSink(lake).write("orders", [event("orders", "u", row, 10, columns)])


def rows(
    con: duckdb.DuckDBPyConnection, name: str, as_of: datetime = SPLIT
) -> list[dict[str, Any]]:
    return queries.run_query(con, queries.get_query(name), as_of).to_pylist()


def test_current_and_point_in_time_status(lake: Path) -> None:
    con = open_lake(lake)

    assert rows(con, "current_status") == [
        {"status": "canceled", "orders": 1},
        {"status": "delivered", "orders": 1},
    ]
    assert rows(con, "status_as_of", datetime(2017, 1, 4)) == [
        {"status": "approved", "orders": 1},
        {"status": "created", "orders": 1},
    ]


def test_status_durations_use_spells(lake: Path) -> None:
    durations = {r["status"]: r for r in rows(open_lake(lake), "status_durations")}

    assert durations["created"]["spells"] == 2
    assert durations["shipped"]["median_hours"] == (T4 - T3).total_seconds() / 3600


def test_customer_moves_counts_the_address_change(lake: Path) -> None:
    [moves] = rows(open_lake(lake), "customer_moves")

    assert moves == {
        "customers": 2,
        "customers_who_moved": 1,
        "address_changes": 1,
        "city_changes": 1,
        "state_changes": 0,
    }


def test_row_history_shows_only_changed_columns(lake: Path) -> None:
    history = queries.row_history(open_lake(lake), "customers_history", "customer_unique_id", "p1")

    assert history.column_names == ["valid_from", "valid_to", "cdc_op", "zip_code_prefix", "city"]


def test_v1_checks_pass_and_v2_queries_are_skipped(lake: Path) -> None:
    report = checks.run_checks(open_lake(lake), SPLIT)

    assert report.ok, report.failed
    assert len(report.skipped) == 2
    assert all("review_score" in s for s in report.skipped)


def test_schema_change_keeps_contracts_and_history(lake: Path, tmp_path: Path) -> None:
    baseline = tmp_path / "baseline.json"
    checks.save_baseline(open_lake(lake), SPLIT, baseline)

    add_review(lake)
    con = open_lake(lake)
    report = checks.run_checks(con, SPLIT, baseline)

    assert report.ok, report.failed
    assert report.skipped == []
    assert rows(con, "reviews_by_status_at_review") == [
        {"status_at_review": "delivered", "reviews": 1, "avg_score": 5.0, "pct_low_scores": 0.0}
    ]
    # The new column is NULL in every version written before the change.
    reviews = con.sql("SELECT count(review_score) FROM orders_history").fetchall()
    assert reviews == [(1,)]


def test_invariant_check_catches_two_current_versions(lake: Path) -> None:
    con = open_lake(lake)
    con.execute("CREATE TABLE broken AS SELECT * FROM orders_history")
    con.execute("UPDATE broken SET is_current = true WHERE order_id = 'o1'")

    assert checks.count_keys_without_one_current(con, "broken", "order_id") == 1
    assert checks.count_broken_chains(con, "broken", "order_id") > 0


def test_missing_lake_is_a_clear_error(tmp_path: Path) -> None:
    with pytest.raises(LakeNotFoundError, match="make consume"):
        open_lake(tmp_path)
