"""SCD Type 2 versioning: turn a batch of change events into rows for one Delta merge.

Every change to a row becomes a new version with `valid_from`/`valid_to` and an
`is_current` flag. A delete becomes a final version with `is_deleted = true`, so the
history records when the row disappeared.

The output of `stage()` is a single Arrow table with two kinds of rows:

* new versions, with `_merge_key` NULL: the merge inserts them;
* one "close" row per key that already has a current version in Delta, with
  `_merge_key` set to the key and `valid_to` set to the start of the first new
  version: the merge uses it to end the old current version.

Doing both in one merge means one Delta commit per batch, so readers never see a key
with two current versions or none.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from itertools import groupby
from typing import Any

import pyarrow as pa

from cdc_pipeline.cdc.events import UTC_MICROS, ChangeEvent

MERGE_KEY = "_merge_key"

SCD2_FIELDS: tuple[pa.Field, ...] = (
    pa.field("valid_from", UTC_MICROS),
    pa.field("valid_to", UTC_MICROS),
    pa.field("is_current", pa.bool_()),
    pa.field("is_deleted", pa.bool_()),
    pa.field("cdc_op", pa.string()),
    pa.field("cdc_lsn", pa.int64()),
    pa.field("cdc_committed_at", UTC_MICROS),
)
SCD2_COLUMNS = frozenset(f.name for f in SCD2_FIELDS)


class SchemaConflictError(ValueError):
    """A column changed type in a way the history table cannot absorb."""


def effective_time(event: ChangeEvent, effective_column: str) -> datetime:
    """When this version became true in the business.

    Uses the row's own timestamp column (for example `updated_at`) when it has one, so
    history follows business time even if events arrive late. Deletes have no new row
    to read it from, so they use the source commit time.
    """
    value = event.row.get(effective_column)
    if not event.is_delete and isinstance(value, datetime):
        return value
    return event.committed_at


def new_events(events: Iterable[ChangeEvent], last_lsn: Mapping[str, int]) -> list[ChangeEvent]:
    """Drop events already in Delta (redelivered by Kafka) and duplicates within the batch.

    An event is already applied when its LSN is not after the LSN of the key's current
    version. Returns the rest sorted by key, then LSN.
    """
    unique = {(e.key, e.lsn): e for e in events if e.lsn > last_lsn.get(e.key, -1)}
    return sorted(unique.values(), key=lambda e: (e.key, e.lsn))


def versions_for_key(events: Sequence[ChangeEvent], effective_column: str) -> list[dict[str, Any]]:
    """One version row per event for a single key; events must be in LSN order."""
    starts = [effective_time(e, effective_column) for e in events]
    ends: list[datetime | None] = [*starts[1:], None]
    return [
        {
            **event.row,
            "valid_from": start,
            "valid_to": end,
            "is_current": end is None,
            "is_deleted": event.is_delete,
            "cdc_op": event.op,
            "cdc_lsn": event.lsn,
            "cdc_committed_at": event.committed_at,
            MERGE_KEY: None,
        }
        for event, start, end in zip(events, starts, ends, strict=True)
    ]


def batch_schema(events: Sequence[ChangeEvent]) -> pa.Schema:
    """Union of the row schemas in the batch, plus the SCD2 columns.

    A batch can straddle a source schema change, so later events may have more columns.
    Every column is nullable here: close rows and older events leave new columns empty.
    """
    try:
        rows = pa.unify_schemas([e.schema for e in events])
    except (pa.ArrowInvalid, pa.ArrowTypeError) as error:
        raise SchemaConflictError(f"column types differ within one batch: {error}") from error
    fields = [f.with_nullable(True) for f in rows if f.name not in SCD2_COLUMNS]
    return pa.schema([*fields, *SCD2_FIELDS, pa.field(MERGE_KEY, pa.string())])


def stage(
    events: Iterable[ChangeEvent], last_lsn: Mapping[str, int], effective_column: str
) -> pa.Table | None:
    """Build the merge source for one table. Returns None when nothing is new."""
    pending = new_events(events, last_lsn)
    if not pending:
        return None

    rows: list[dict[str, Any]] = []
    for key, group in groupby(pending, key=lambda e: e.key):
        versions = versions_for_key(list(group), effective_column)
        if key in last_lsn:
            rows.append({MERGE_KEY: key, "valid_to": versions[0]["valid_from"]})
        rows.extend(versions)
    return pa.Table.from_pylist(rows, schema=batch_schema(pending))
