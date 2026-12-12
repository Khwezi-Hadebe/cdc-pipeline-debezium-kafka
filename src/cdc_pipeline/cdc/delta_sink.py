"""Write SCD Type 2 history to Delta Lake tables with delta-rs.

One Delta table per source table, at `<lake_dir>/<table>_history`. Each batch is one
MERGE: it closes the current version of every changed key and inserts the new
versions in the same commit. New source columns are added to the Delta schema by the
merge (`merge_schema=True`); a column that changes type stops the consumer instead.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable, write_deltalake

from cdc_pipeline.cdc import scd2
from cdc_pipeline.cdc.events import ChangeEvent

STRING_TYPES = (pa.string(), pa.large_string(), pa.string_view())


@dataclass(frozen=True)
class WriteResult:
    """What one batch did to one history table."""

    table: str
    inserted: int  # new versions
    closed: int  # previous current versions that were ended
    skipped: int  # events already in the table (redelivered)
    new_columns: tuple[str, ...]


def _same_type(left: pa.DataType, right: pa.DataType) -> bool:
    # Delta has one string type; Arrow has three spellings of it.
    if left in STRING_TYPES and right in STRING_TYPES:
        return True
    return bool(left == right)


def check_schema(table: str, current: pa.Schema, incoming: pa.Schema) -> tuple[str, ...]:
    """Return the columns `incoming` adds. Raise if a shared column changed type."""
    for field in incoming:
        if field.name in current.names:
            existing = current.field(field.name).type
            if not _same_type(existing, field.type):
                raise scd2.SchemaConflictError(
                    f"{table}.{field.name} changed type from {existing} to {field.type}. "
                    "This needs a planned migration of the history table; "
                    "the consumer has stopped without committing the batch."
                )
    return tuple(name for name in incoming.names if name not in current.names)


class DeltaSink:
    """Keeps one SCD Type 2 history table per source table."""

    def __init__(self, lake_dir: Path, effective_column: str = "updated_at") -> None:
        self.lake_dir = lake_dir
        self.effective_column = effective_column

    def table_path(self, table: str) -> Path:
        return self.lake_dir / f"{table}_history"

    def write(self, table: str, events: Sequence[ChangeEvent]) -> WriteResult:
        """Apply a batch of events for one source table."""
        path = self.table_path(table)
        key_column = events[0].key_column
        existing = DeltaTable(path) if DeltaTable.is_deltatable(str(path)) else None
        last_lsn = (
            self._current_lsns(existing, key_column, {e.key for e in events}) if existing else {}
        )

        staged = scd2.stage(events, last_lsn, self.effective_column)
        if staged is None:
            return WriteResult(table, 0, 0, len(events), ())

        versions = staged.filter(pc.is_null(staged[scd2.MERGE_KEY])).drop_columns([scd2.MERGE_KEY])
        closes = staged.num_rows - versions.num_rows
        skipped = len(events) - versions.num_rows

        if existing is None:
            path.parent.mkdir(parents=True, exist_ok=True)
            write_deltalake(str(path), versions)
            return WriteResult(table, versions.num_rows, 0, skipped, ())

        current_schema = pa.schema(existing.schema().to_arrow())
        new_columns = check_schema(table, current_schema, versions.schema)
        result = (
            existing.merge(
                staged,
                predicate=f"t.{key_column} = s.{scd2.MERGE_KEY} AND t.is_current",
                source_alias="s",
                target_alias="t",
                merge_schema=True,
            )
            .when_matched_update(updates={"valid_to": "s.valid_to", "is_current": "false"})
            .when_not_matched_insert_all(
                predicate=f"s.{scd2.MERGE_KEY} IS NULL", except_cols=[scd2.MERGE_KEY]
            )
            .execute()
        )
        if result["num_target_rows_updated"] != closes:
            raise RuntimeError(
                f"{table}: expected to close {closes} versions, closed "
                f"{result['num_target_rows_updated']}; the history table may be inconsistent"
            )
        return WriteResult(table, versions.num_rows, closes, skipped, new_columns)

    @staticmethod
    def _current_lsns(dt: DeltaTable, key_column: str, keys: set[str]) -> dict[str, int]:
        """LSN of the current version of each key in `keys` that exists in the table."""
        current = dt.to_pyarrow_dataset().to_table(
            columns=[key_column, "cdc_lsn"], filter=pc.field("is_current")
        )
        # delta-rs may read strings back as string_view; compare as plain strings.
        current_keys = current[key_column].cast(pa.string())
        wanted = current.filter(pc.is_in(current_keys, value_set=pa.array(list(keys))))
        return dict(zip(wanted[key_column].to_pylist(), wanted["cdc_lsn"].to_pylist(), strict=True))
