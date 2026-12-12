"""The downstream queries and the output contract each one promises.

The SQL lives in sql/downstream/. A query's `columns` are its contract: the schema
change must not alter them. Queries that need a column added later list it in
`requires` and are skipped, not failed, until it exists.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import duckdb
import pyarrow as pa

from cdc_pipeline.config import PROJECT_ROOT
from cdc_pipeline.downstream.lake import columns_of

SQL_DIR = PROJECT_ROOT / "sql" / "downstream"


@dataclass(frozen=True)
class Query:
    """One downstream SQL file and its contract."""

    name: str
    description: str
    columns: tuple[str, ...]
    requires: tuple[str, ...] = ()  # "table.column" the query needs to run
    takes_as_of: bool = False

    @property
    def sql(self) -> str:
        return (SQL_DIR / f"{self.name}.sql").read_text()


QUERIES: tuple[Query, ...] = (
    Query("current_status", "orders per status now", ("status", "orders")),
    Query(
        "status_as_of",
        "orders per status at a point in time",
        ("status", "orders"),
        takes_as_of=True,
    ),
    Query(
        "status_durations",
        "time spent in each status",
        ("status", "spells", "median_hours", "p90_hours"),
    ),
    Query(
        "customer_moves",
        "repeat buyers whose address changed",
        ("customers", "customers_who_moved", "address_changes", "city_changes", "state_changes"),
    ),
    Query(
        "reviews_by_status_at_review",
        "order status when the review was left (schema v2)",
        ("status_at_review", "reviews", "avg_score", "pct_low_scores"),
        requires=("orders_history.review_score",),
    ),
    Query(
        "reviews_by_punctuality",
        "review scores for on-time and late deliveries (schema v2)",
        ("delivery", "reviews", "avg_score", "pct_low_scores"),
        requires=("orders_history.review_score",),
    ),
)


def get_query(name: str) -> Query:
    for query in QUERIES:
        if query.name == name:
            return query
    raise KeyError(f"unknown query {name!r}; choose from {', '.join(q.name for q in QUERIES)}")


def missing_requirements(con: duckdb.DuckDBPyConnection, query: Query) -> list[str]:
    """The required columns that do not exist yet (empty when the query can run)."""
    missing = []
    for requirement in query.requires:
        table, column = requirement.split(".")
        if column not in columns_of(con, table):
            missing.append(requirement)
    return missing


def run_query(
    con: duckdb.DuckDBPyConnection, query: Query, as_of: datetime | None = None
) -> pa.Table:
    """Run a downstream query. `as_of` is required for point-in-time queries."""
    if query.takes_as_of:
        if as_of is None:
            raise ValueError(f"{query.name} needs an as_of time")
        moment = as_of if as_of.tzinfo else as_of.replace(tzinfo=UTC)
        return con.sql(query.sql, params={"as_of": moment}).to_arrow_table()
    return con.sql(query.sql).to_arrow_table()


SCD2_SHOWN = ("valid_from", "valid_to", "cdc_op")


def row_history(con: duckdb.DuckDBPyConnection, table: str, key_column: str, key: str) -> pa.Table:
    """Every version of one row, showing only the columns that changed between versions
    (plus the validity window), so the history reads like a changelog."""
    versions = con.sql(
        f"SELECT * FROM {table} WHERE {key_column} = $key ORDER BY valid_from, cdc_lsn",
        params={"key": key},
    ).to_arrow_table()
    changed = [
        name
        for name in versions.column_names
        if name not in (*SCD2_SHOWN, "updated_at", "cdc_lsn", "cdc_committed_at", "is_current")
        and len(set(versions[name].to_pylist())) > 1
    ]
    return versions.select([*SCD2_SHOWN, *changed])


def _cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return f"{value:%Y-%m-%d %H:%M}"
    return str(value)


def format_table(table: pa.Table) -> str:
    """Render a small Arrow table as aligned plain text for the terminal."""
    headers = table.column_names
    rows = [[_cell(v) for v in row.values()] for row in table.to_pylist()]
    widths = [max([len(h), *(len(r[i]) for r in rows)]) for i, h in enumerate(headers)]
    lines = ["  ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True))]
    lines.append("  ".join("-" * w for w in widths))
    lines += ["  ".join(v.ljust(w) for v, w in zip(row, widths, strict=True)) for row in rows]
    return "\n".join(lines)
