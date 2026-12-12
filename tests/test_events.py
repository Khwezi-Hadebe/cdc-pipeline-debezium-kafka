import json
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pytest

from cdc_pipeline.cdc.events import (
    UTC_MICROS,
    UnsupportedTypeError,
    arrow_type,
    convert_value,
    parse_event,
)
from tests.debezium import message

FIXTURE = Path(__file__).parent / "fixtures" / "orders_snapshot_event.json"


def test_parses_a_real_debezium_snapshot_event() -> None:
    captured = json.loads(FIXTURE.read_text())

    event = parse_event(
        json.dumps(captured["key"]).encode(), json.dumps(captured["value"]).encode()
    )

    assert event is not None
    assert (event.table, event.op, event.key_column) == ("orders", "r", "order_id")
    assert event.key == "81e5043198a44ddeb226002ff55d8ad4"
    assert event.row["status"] == "delivered"
    assert event.row["purchased_at"] == datetime(2017, 1, 9, 0, 37, 18, tzinfo=UTC)
    assert event.row["approved_at"] is not None
    assert event.schema.field("purchased_at").type == UTC_MICROS
    assert not event.schema.field("purchased_at").nullable
    assert event.schema.field("approved_at").nullable
    assert event.lsn == 36667928


def test_delete_uses_the_before_image() -> None:
    row = {"order_id": "o1", "status": "canceled", "updated_at": datetime(2017, 1, 2)}

    event = parse_event(*message("d", row, lsn=10))

    assert event is not None
    assert event.is_delete
    assert event.row["status"] == "canceled"


@pytest.mark.parametrize("op", ["t", "m"])
def test_non_row_events_are_ignored(op: str) -> None:
    key, value = message("c", {"order_id": "o1", "status": "x", "updated_at": None}, lsn=1)
    patched = json.loads(value)
    patched["payload"]["op"] = op

    assert parse_event(key, json.dumps(patched).encode()) is None


def test_tombstones_are_ignored() -> None:
    assert parse_event(b'{"payload": {"order_id": "o1"}}', None) is None


def test_semantic_types_map_to_arrow_types() -> None:
    assert arrow_type({"field": "d", "type": "int32", "name": "io.debezium.time.Date"}) == (
        pa.date32()
    )
    assert arrow_type({"field": "n", "type": "int16"}) == pa.int16()
    assert convert_value(17532, "io.debezium.time.Date") == date(2018, 1, 1)
    assert convert_value("2017-01-01T12:00:00+02:00", "io.debezium.time.ZonedTimestamp") == (
        datetime(2017, 1, 1, 10, tzinfo=UTC)
    )


def test_unknown_types_fail_loudly() -> None:
    with pytest.raises(UnsupportedTypeError, match="geom"):
        arrow_type({"field": "geom", "type": "struct", "name": "io.debezium.data.geometry"})
