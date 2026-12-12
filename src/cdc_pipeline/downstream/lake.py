"""Open the Delta history tables for SQL with DuckDB.

Each Delta table is read into an Arrow table (the latest Delta version) and registered
with an in-memory DuckDB connection. At this project's size (tens of thousands of
versions) that takes well under a second; a bigger lake would use DuckDB's own Delta
extension or a query engine instead.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable

HISTORY_TABLES = ("orders_history", "customers_history")


class LakeNotFoundError(FileNotFoundError):
    """A history table has not been written yet (run the consumer first)."""


def read_history(path: Path) -> pa.Table:
    """Read a Delta table, turning delta-rs `string_view` columns into plain strings
    (DuckDB cannot push filters down into `string_view` columns of Arrow streams)."""
    table = DeltaTable(str(path)).to_pyarrow_dataset().to_table()
    schema = pa.schema(
        f.with_type(pa.string()) if f.type == pa.string_view() else f for f in table.schema
    )
    return table.cast(schema)


def open_lake(lake_dir: Path) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection with one table per history table, in UTC."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    for name in HISTORY_TABLES:
        path = lake_dir / name
        if not DeltaTable.is_deltatable(str(path)):
            raise LakeNotFoundError(f"no Delta table at {path}; run `make consume` first")
        con.register(name, read_history(path))
    return con


def columns_of(con: duckdb.DuckDBPyConnection, table: str) -> set[str]:
    """Column names of a registered table."""
    return {row[0] for row in con.execute(f"DESCRIBE {table}").fetchall()}
