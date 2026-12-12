"""Build Debezium-shaped messages and events for tests, matching the real JSON format
(see fixtures/orders_snapshot_event.json, captured from the running connector)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from cdc_pipeline.cdc.events import ChangeEvent, parse_event

MICRO_TS = "io.debezium.time.MicroTimestamp"

# (column, Connect type, semantic name, optional)
ORDER_COLUMNS: list[tuple[str, str, str | None, bool]] = [
    ("order_id", "string", None, False),
    ("status", "string", None, False),
    ("updated_at", "int64", MICRO_TS, False),
]
REVIEW_COLUMN = ("review_score", "int16", None, True)


def micros(value: datetime) -> int:
    return int(value.replace(tzinfo=UTC).timestamp() * 1_000_000)


def _row_schema(side: str, columns: list[tuple[str, str, str | None, bool]]) -> dict[str, Any]:
    fields = []
    for name, kind, semantic, optional in columns:
        field: dict[str, Any] = {"type": kind, "optional": optional, "field": name}
        if semantic:
            field["name"] = semantic
        fields.append(field)
    return {"type": "struct", "fields": fields, "optional": True, "field": side}


def message(
    op: str,
    row: dict[str, Any],
    lsn: int,
    columns: list[tuple[str, str, str | None, bool]] = ORDER_COLUMNS,
    table: str = "orders",
    committed_at: datetime = datetime(2026, 1, 1),
) -> tuple[bytes, bytes]:
    """Return (key, value) bytes for one change. `row` uses Python datetimes."""
    key_column = columns[0][0]
    encoded = {k: micros(v) if isinstance(v, datetime) else v for k, v in row.items()}
    before, after = (encoded, None) if op == "d" else (None, encoded)
    value = {
        "schema": {
            "type": "struct",
            "fields": [_row_schema("before", columns), _row_schema("after", columns)],
            "name": f"shop.public.{table}.Envelope",
        },
        "payload": {
            "before": before,
            "after": after,
            "source": {
                "table": table,
                "lsn": lsn,
                "ts_ms": micros(committed_at) // 1000,
            },
            "op": op,
        },
    }
    key = {
        "schema": {"type": "struct", "fields": [{"type": "string", "field": key_column}]},
        "payload": {key_column: row[key_column]},
    }
    return json.dumps(key).encode(), json.dumps(value).encode()


FULL_ORDER_COLUMNS: list[tuple[str, str, str | None, bool]] = [
    ("order_id", "string", None, False),
    ("customer_unique_id", "string", None, False),
    ("status", "string", None, False),
    ("purchased_at", "int64", MICRO_TS, False),
    ("approved_at", "int64", MICRO_TS, True),
    ("shipped_at", "int64", MICRO_TS, True),
    ("delivered_at", "int64", MICRO_TS, True),
    ("estimated_delivery_at", "int64", MICRO_TS, True),
    ("updated_at", "int64", MICRO_TS, False),
]
CUSTOMER_COLUMNS: list[tuple[str, str, str | None, bool]] = [
    ("customer_unique_id", "string", None, False),
    ("zip_code_prefix", "string", None, False),
    ("city", "string", None, False),
    ("state", "string", None, False),
    ("updated_at", "int64", MICRO_TS, False),
]


def event(
    table: str,
    op: str,
    row: dict[str, Any],
    lsn: int,
    columns: list[tuple[str, str, str | None, bool]],
) -> ChangeEvent:
    """A parsed event for any table; columns missing from `row` are NULL."""
    full_row = {name: row.get(name) for name, *_ in columns}
    parsed = parse_event(*message(op, full_row, lsn, columns, table=table))
    assert parsed is not None
    return parsed


def order_event(
    op: str,
    order_id: str,
    status: str,
    at: datetime,
    lsn: int,
    review_score: int | None = None,
) -> ChangeEvent:
    """A parsed orders event; pass `review_score` to use the v2 schema."""
    row: dict[str, Any] = {"order_id": order_id, "status": status, "updated_at": at}
    columns = ORDER_COLUMNS
    if review_score is not None:
        row["review_score"] = review_score
        columns = [*ORDER_COLUMNS, REVIEW_COLUMN]
    event = parse_event(*message(op, row, lsn, columns))
    assert event is not None
    return event
