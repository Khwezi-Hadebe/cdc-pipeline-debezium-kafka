"""Parse Debezium change events (JSON converter with schemas) into typed records.

A Debezium value message has two parts: `schema`, which describes the row's columns
and their types, and `payload`, which holds `before`, `after`, `op` and `source`
metadata. Keeping the schema lets the consumer type every column correctly and notice
when the source table gains a column.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pyarrow as pa

UTC_MICROS = pa.timestamp("us", tz="UTC")
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Debezium operations: c = insert, u = update, d = delete, r = snapshot read.
ROW_OPS = frozenset({"c", "u", "d", "r"})

# Plain Kafka Connect types.
PRIMITIVE_TYPES: Mapping[str, pa.DataType] = {
    "boolean": pa.bool_(),
    "int8": pa.int8(),
    "int16": pa.int16(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "float": pa.float32(),
    "float32": pa.float32(),
    "double": pa.float64(),
    "float64": pa.float64(),
    "string": pa.string(),
}

# Debezium "semantic" types: an int64 or string that really means a time or a date.
SEMANTIC_TYPES: Mapping[str, pa.DataType] = {
    "io.debezium.time.MicroTimestamp": UTC_MICROS,
    "io.debezium.time.Timestamp": UTC_MICROS,
    "io.debezium.time.ZonedTimestamp": UTC_MICROS,
    "io.debezium.time.Date": pa.date32(),
}


class UnsupportedTypeError(ValueError):
    """A source column has a type this consumer does not know how to store."""


@dataclass(frozen=True)
class ChangeEvent:
    """One row-level change, with the row already converted to Python values."""

    table: str
    op: str
    key_column: str
    key: str
    row: dict[str, Any]  # `after`, or `before` for a delete
    schema: pa.Schema  # Arrow schema of `row`
    lsn: int  # Postgres log sequence number: orders changes to the same row
    committed_at: datetime  # when the source transaction committed

    @property
    def is_delete(self) -> bool:
        return self.op == "d"


def arrow_type(field: Mapping[str, Any]) -> pa.DataType:
    """Map one Kafka Connect schema field to an Arrow type."""
    semantic: str | None = field.get("name")
    if semantic is not None and semantic in SEMANTIC_TYPES:
        return SEMANTIC_TYPES[semantic]
    if semantic is None and field["type"] in PRIMITIVE_TYPES:
        return PRIMITIVE_TYPES[field["type"]]
    raise UnsupportedTypeError(
        f"column {field['field']!r}: type {field['type']!r} ({semantic or 'no semantic name'})"
    )


def arrow_schema(row_schema: Mapping[str, Any]) -> pa.Schema:
    """Arrow schema for the `before`/`after` struct of a Debezium value schema."""
    return pa.schema(
        pa.field(f["field"], arrow_type(f), nullable=bool(f.get("optional", False)))
        for f in row_schema["fields"]
    )


def convert_value(value: Any, semantic: str | None) -> Any:
    """Convert a JSON value to the Python value Arrow expects for its type."""
    if value is None:
        return None
    if semantic == "io.debezium.time.MicroTimestamp":
        return EPOCH + timedelta(microseconds=value)
    if semantic == "io.debezium.time.Timestamp":
        return EPOCH + timedelta(milliseconds=value)
    if semantic == "io.debezium.time.ZonedTimestamp":
        return datetime.fromisoformat(value).astimezone(UTC)
    if semantic == "io.debezium.time.Date":
        return date(1970, 1, 1) + timedelta(days=value)
    return value


def convert_row(row: Mapping[str, Any], row_schema: Mapping[str, Any]) -> dict[str, Any]:
    """Convert every column of a `before`/`after` row."""
    return {
        f["field"]: convert_value(row.get(f["field"]), f.get("name")) for f in row_schema["fields"]
    }


def _row_schema(value_schema: Mapping[str, Any], side: str) -> Mapping[str, Any]:
    for field in value_schema["fields"]:
        if field["field"] == side:
            return field  # type: ignore[no-any-return]
    raise ValueError(f"value schema has no {side!r} field")


def parse_key(raw_key: bytes) -> tuple[str, str]:
    """Return (key column, key value). Only single-column primary keys are supported."""
    payload = json.loads(raw_key)["payload"]
    if len(payload) != 1:
        raise ValueError(f"expected a single-column primary key, got {sorted(payload)}")
    [(column, value)] = payload.items()
    return column, str(value)


def parse_event(raw_key: bytes | None, raw_value: bytes | None) -> ChangeEvent | None:
    """Parse one Kafka message. Returns None for messages that carry no row change
    (tombstones, truncates, logical decoding messages)."""
    if raw_key is None or raw_value is None:
        return None
    message = json.loads(raw_value)
    payload = message["payload"]
    if payload.get("op") not in ROW_OPS:
        return None

    side = "before" if payload["op"] == "d" else "after"
    row_schema = _row_schema(message["schema"], side)
    key_column, key = parse_key(raw_key)
    source = payload["source"]
    return ChangeEvent(
        table=source["table"],
        op=payload["op"],
        key_column=key_column,
        key=key,
        row=convert_row(payload[side], row_schema),
        schema=arrow_schema(row_schema),
        lsn=int(source["lsn"]),
        committed_at=EPOCH + timedelta(milliseconds=source["ts_ms"]),
    )
