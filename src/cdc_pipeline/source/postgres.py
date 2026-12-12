"""Data access for the source database: migrations and applying replayed changes."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

from cdc_pipeline.source.replay import Change

MIGRATION_FILE = re.compile(r"^(\d{3})_(\w+)\.sql$")


@dataclass(frozen=True)
class Migration:
    """One numbered SQL file in sql/migrations."""

    version: int
    name: str
    path: Path


@dataclass
class ApplyStats:
    """What happened when a batch of changes was written."""

    written: int = 0
    unchanged: int = 0  # the row already had these values, so Postgres wrote nothing


def find_migrations(directory: Path) -> list[Migration]:
    """Migrations in version order. File names look like `001_create_tables.sql`."""
    migrations = []
    for path in directory.iterdir():
        match = MIGRATION_FILE.match(path.name)
        if match:
            migrations.append(Migration(int(match.group(1)), match.group(2), path))
    return sorted(migrations, key=lambda m: m.version)


def applied_versions(conn: psycopg.Connection) -> set[int]:
    """Versions recorded in schema_migrations (the table is created if missing)."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version    integer PRIMARY KEY,
            name       text NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    return {row[0] for row in conn.execute("SELECT version FROM schema_migrations")}


def migrate(conn: psycopg.Connection, directory: Path, target: int | None = None) -> list[str]:
    """Apply pending migrations up to `target` (all if None), each in its own transaction."""
    done = applied_versions(conn)
    conn.commit()
    applied = []
    for migration in find_migrations(directory):
        if migration.version in done or (target is not None and migration.version > target):
            continue
        with conn.transaction():
            conn.execute(migration.path.read_text())
            conn.execute(
                "INSERT INTO schema_migrations (version, name) VALUES (%s, %s)",
                (migration.version, migration.name),
            )
        applied.append(f"{migration.version:03d}_{migration.name}")
    return applied


def has_column(conn: psycopg.Connection, table: str, column: str) -> bool:
    """True when `table` has `column` (used to tell schema v1 from v2)."""
    row = conn.execute(
        """
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s AND column_name = %s
        """,
        (table, column),
    ).fetchone()
    return row is not None


def _distinct(columns: list[str], left: str, right: str) -> sql.Composed:
    """`(left.a, left.b) IS DISTINCT FROM (right.a, right.b)`: skip no-op writes."""
    lhs = sql.SQL(", ").join(sql.Identifier(left, c) for c in columns)
    rhs = sql.SQL(", ").join(sql.Identifier(right, c) for c in columns)
    return sql.SQL("({}) IS DISTINCT FROM ({})").format(lhs, rhs)


def upsert_statement(change: Change) -> sql.Composed:
    """INSERT ... ON CONFLICT DO UPDATE, only when a value actually differs."""
    columns = list(change.values)
    all_columns = [change.key_column, *columns, "updated_at"]
    return sql.SQL(
        "INSERT INTO {table} ({cols}) VALUES ({params}) "
        "ON CONFLICT ({key}) DO UPDATE SET {sets} WHERE {changed}"
    ).format(
        table=sql.Identifier(change.table),
        cols=sql.SQL(", ").join(map(sql.Identifier, all_columns)),
        params=sql.SQL(", ").join(sql.Placeholder() * len(all_columns)),
        key=sql.Identifier(change.key_column),
        sets=sql.SQL(", ").join(
            sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c))
            for c in [*columns, "updated_at"]
        ),
        changed=_distinct(columns, change.table, "excluded"),
    )


def update_statement(change: Change) -> sql.Composed:
    """UPDATE the given columns of one row, only when a value actually differs."""
    columns = list(change.values)
    new_values = sql.SQL(", ").join(sql.Placeholder() * len(columns))
    current = sql.SQL(", ").join(map(sql.Identifier, columns))
    return sql.SQL(
        "UPDATE {table} SET {sets}, updated_at = %s "
        "WHERE {key} = %s AND ({current}) IS DISTINCT FROM ({new_values})"
    ).format(
        table=sql.Identifier(change.table),
        sets=sql.SQL(", ").join(sql.SQL("{c} = %s").format(c=sql.Identifier(c)) for c in columns),
        key=sql.Identifier(change.key_column),
        current=current,
        new_values=new_values,
    )


def _parameters(change: Change) -> tuple[object, ...]:
    values = tuple(change.values.values())
    if change.upsert:
        return (change.key, *values, change.at)
    return (*values, change.at, change.key, *values)


def apply_changes(
    conn: psycopg.Connection, changes: Iterable[Change], commit_every: int = 500
) -> ApplyStats:
    """Write changes in order, committing every `commit_every` changes.

    Each commit becomes one Postgres transaction, so Debezium sees realistic small
    transactions rather than one huge one.
    """
    stats = ApplyStats()
    pending = 0
    for change in changes:
        statement = upsert_statement(change) if change.upsert else update_statement(change)
        cursor = conn.execute(statement, _parameters(change))
        if cursor.rowcount:
            stats.written += 1
        else:
            stats.unchanged += 1
        pending += 1
        if pending >= commit_every:
            conn.commit()
            pending = 0
    conn.commit()
    return stats


def connect(conninfo: str) -> psycopg.Connection:
    """Open a connection to the source database."""
    return psycopg.connect(conninfo)
