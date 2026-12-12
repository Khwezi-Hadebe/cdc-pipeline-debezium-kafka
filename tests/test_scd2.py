from datetime import UTC, datetime

import pyarrow as pa
import pytest

from cdc_pipeline.cdc.scd2 import (
    MERGE_KEY,
    SchemaConflictError,
    batch_schema,
    effective_time,
    new_events,
    stage,
)
from tests.debezium import order_event

T1 = datetime(2017, 1, 2, 10)
T2 = datetime(2017, 1, 3, 9)
T3 = datetime(2017, 1, 8, 16)


def utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC)


def test_each_change_becomes_a_version_and_only_the_last_is_current() -> None:
    events = [
        order_event("c", "o1", "created", T1, lsn=1),
        order_event("u", "o1", "approved", T2, lsn=2),
        order_event("u", "o1", "delivered", T3, lsn=3),
    ]

    rows = stage(events, {}, "updated_at").to_pylist()  # type: ignore[union-attr]

    assert [(r["status"], r["valid_from"], r["valid_to"], r["is_current"]) for r in rows] == [
        ("created", utc(T1), utc(T2), False),
        ("approved", utc(T2), utc(T3), False),
        ("delivered", utc(T3), None, True),
    ]
    assert all(r[MERGE_KEY] is None for r in rows)


def test_existing_key_gets_a_close_row_ending_at_the_first_new_version() -> None:
    events = [order_event("u", "o1", "shipped", T2, lsn=7)]

    rows = stage(events, {"o1": 5}, "updated_at").to_pylist()  # type: ignore[union-attr]

    close, version = rows
    assert (close[MERGE_KEY], close["valid_to"]) == ("o1", utc(T2))
    assert version[MERGE_KEY] is None and version["is_current"]


def test_redelivered_and_duplicate_events_are_dropped() -> None:
    old = order_event("u", "o1", "approved", T2, lsn=5)
    new = order_event("u", "o1", "shipped", T3, lsn=9)

    kept = new_events([old, new, new], {"o1": 5})

    assert kept == [new]
    assert stage([old], {"o1": 5}, "updated_at") is None


def test_events_are_ordered_by_lsn_not_arrival() -> None:
    late = order_event("u", "o1", "approved", T2, lsn=2)
    early = order_event("c", "o1", "created", T1, lsn=1)

    assert [e.lsn for e in new_events([late, early], {})] == [1, 2]


def test_delete_is_a_final_version_timed_by_the_commit() -> None:
    delete = order_event("d", "o1", "created", T1, lsn=4)

    [row] = stage([delete], {}, "updated_at").to_pylist()  # type: ignore[union-attr]

    assert row["is_deleted"] and row["is_current"]
    assert row["valid_from"] == delete.committed_at
    assert effective_time(delete, "updated_at") == delete.committed_at


def test_batch_spanning_a_new_column_unions_the_schemas() -> None:
    events = [
        order_event("c", "o1", "created", T1, lsn=1),
        order_event("u", "o1", "delivered", T2, lsn=2, review_score=5),
    ]

    table = stage(events, {}, "updated_at")

    assert table is not None
    assert table.schema.field("review_score").type == pa.int16()
    assert table.column("review_score").to_pylist() == [None, 5]


def test_batch_with_conflicting_types_is_rejected() -> None:
    first = order_event("c", "o1", "created", T1, lsn=1)
    changed = order_event("u", "o1", "approved", T2, lsn=2)
    retyped = changed.__class__(
        **{**changed.__dict__, "schema": changed.schema.set(1, pa.field("status", pa.int64()))}
    )

    with pytest.raises(SchemaConflictError):
        batch_schema([first, retyped])
