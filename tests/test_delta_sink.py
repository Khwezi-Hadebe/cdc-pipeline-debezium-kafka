"""The Delta sink against real Delta tables in a temporary directory."""

from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable

from cdc_pipeline.cdc.delta_sink import DeltaSink, check_schema
from cdc_pipeline.cdc.scd2 import SchemaConflictError
from tests.debezium import order_event

T1 = datetime(2017, 1, 2, 10)
T2 = datetime(2017, 1, 3, 9)
T3 = datetime(2017, 1, 8, 16)


def history(sink: DeltaSink) -> list[dict[str, object]]:
    rows = DeltaTable(sink.table_path("orders")).to_pyarrow_dataset().to_table().to_pylist()
    return sorted(rows, key=lambda r: (str(r["order_id"]), int(str(r["cdc_lsn"]))))


@pytest.fixture
def sink(tmp_path: Path) -> DeltaSink:
    return DeltaSink(tmp_path / "lake")


def test_updates_across_batches_close_the_previous_version(sink: DeltaSink) -> None:
    sink.write("orders", [order_event("c", "o1", "created", T1, 1)])
    result = sink.write(
        "orders",
        [order_event("u", "o1", "approved", T2, 2), order_event("c", "o2", "created", T2, 3)],
    )

    assert (result.inserted, result.closed) == (2, 1)
    rows = history(sink)
    assert [(r["order_id"], r["status"], r["is_current"]) for r in rows] == [
        ("o1", "created", False),
        ("o1", "approved", True),
        ("o2", "created", True),
    ]
    assert rows[0]["valid_to"] == rows[1]["valid_from"]


def test_redelivered_batch_changes_nothing(sink: DeltaSink) -> None:
    batch = [order_event("c", "o1", "created", T1, 1), order_event("u", "o1", "approved", T2, 2)]
    sink.write("orders", batch)
    version = DeltaTable(sink.table_path("orders")).version()

    result = sink.write("orders", batch)

    assert (result.inserted, result.skipped) == (0, 2)
    assert DeltaTable(sink.table_path("orders")).version() == version
    assert len(history(sink)) == 2


def test_delete_closes_the_row_with_a_deleted_version(sink: DeltaSink) -> None:
    sink.write("orders", [order_event("c", "o1", "created", T1, 1)])
    sink.write("orders", [order_event("d", "o1", "created", T1, 2)])

    current = [r for r in history(sink) if r["is_current"]]

    assert len(current) == 1
    assert current[0]["is_deleted"] is True


def test_new_source_column_is_added_and_old_rows_stay_null(sink: DeltaSink) -> None:
    sink.write("orders", [order_event("c", "o1", "created", T1, 1)])

    result = sink.write("orders", [order_event("u", "o1", "delivered", T3, 2, review_score=4)])

    assert result.new_columns == ("review_score",)
    assert [r["review_score"] for r in history(sink)] == [None, 4]


def test_changed_column_type_is_refused() -> None:
    current = pa.schema([("status", pa.string()), ("review_score", pa.int16())])
    incoming = pa.schema([("status", pa.string_view()), ("review_score", pa.int64())])

    with pytest.raises(SchemaConflictError, match=r"orders\.review_score changed type"):
        check_schema("orders", current, incoming)
