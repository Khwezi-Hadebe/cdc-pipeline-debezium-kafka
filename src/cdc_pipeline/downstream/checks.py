"""Checks that prove the history is sound and downstream consumers still work.

Three kinds of check, run by `cdc check`:

1. SCD2 invariants: exactly one current version per key, and each version ends exactly
   where the next one starts (no gaps, no overlaps).
2. Query contracts: every downstream query runs and returns exactly its promised columns.
3. Baseline (optional): a point-in-time answer saved before the schema change is still
   the same after it, so history that already existed was not rewritten.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import duckdb

from cdc_pipeline.downstream.queries import QUERIES, get_query, missing_requirements, run_query

HISTORY_KEYS = {"orders_history": "order_id", "customers_history": "customer_unique_id"}


@dataclass
class CheckReport:
    """Outcome of all checks. `ok` is False if anything failed."""

    passed: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failed

    def expect(self, condition: bool, name: str, detail: str = "") -> None:
        if condition:
            self.passed.append(name)
        else:
            self.failed.append(f"{name}: {detail}" if detail else name)


def _count(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    """Run a `SELECT count(*) ...` and return the number."""
    [(count,)] = con.sql(sql).fetchall()
    return int(count)


def count_keys_without_one_current(con: duckdb.DuckDBPyConnection, table: str, key: str) -> int:
    return _count(
        con,
        f"""
        SELECT count(*) FROM (
            SELECT {key} FROM {table}
            GROUP BY {key}
            HAVING count(*) FILTER (WHERE is_current) <> 1
        )
        """,
    )


def count_broken_chains(con: duckdb.DuckDBPyConnection, table: str, key: str) -> int:
    """Versions whose `valid_to` is not the next version's `valid_from`."""
    return _count(
        con,
        f"""
        SELECT count(*) FROM (
            SELECT is_current, valid_to,
                   lead(valid_from) OVER (PARTITION BY {key} ORDER BY valid_from, cdc_lsn)
                       AS next_valid_from
            FROM {table}
        )
        WHERE valid_to IS DISTINCT FROM next_valid_from
           OR is_current <> (next_valid_from IS NULL)
        """,
    )


def check_invariants(con: duckdb.DuckDBPyConnection, report: CheckReport) -> None:
    for table, key in HISTORY_KEYS.items():
        bad_current = count_keys_without_one_current(con, table, key)
        report.expect(
            bad_current == 0, f"{table}: one current version per key", f"{bad_current} keys"
        )
        broken = count_broken_chains(con, table, key)
        report.expect(broken == 0, f"{table}: versions chain without gaps", f"{broken} versions")


def check_contracts(con: duckdb.DuckDBPyConnection, report: CheckReport, as_of: datetime) -> None:
    for query in QUERIES:
        missing = missing_requirements(con, query)
        if missing:
            report.skipped.append(f"query {query.name} (needs {', '.join(missing)})")
            continue
        try:
            result = run_query(con, query, as_of)
        except duckdb.Error as error:
            report.expect(False, f"query {query.name} runs", str(error))
            continue
        columns = tuple(result.column_names)
        report.expect(
            columns == query.columns,
            f"query {query.name} keeps its columns",
            f"expected {query.columns}, got {columns}",
        )


def save_baseline(con: duckdb.DuckDBPyConnection, as_of: datetime, path: Path) -> None:
    """Save the point-in-time status counts at `as_of`, to compare after a change."""
    rows = run_query(con, get_query("status_as_of"), as_of).to_pylist()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"as_of": as_of.isoformat(), "rows": rows}, indent=2) + "\n")


def check_baseline(con: duckdb.DuckDBPyConnection, report: CheckReport, path: Path) -> None:
    saved = json.loads(path.read_text())
    as_of = datetime.fromisoformat(saved["as_of"])
    now = run_query(con, get_query("status_as_of"), as_of).to_pylist()
    report.expect(
        now == saved["rows"],
        f"status as of {as_of:%Y-%m-%d} unchanged since {path.name}",
        f"saved {saved['rows']}, now {now}",
    )


def run_checks(
    con: duckdb.DuckDBPyConnection, as_of: datetime, baseline: Path | None = None
) -> CheckReport:
    report = CheckReport()
    check_invariants(con, report)
    check_contracts(con, report, as_of)
    if baseline is not None:
        check_baseline(con, report, baseline)
    return report
