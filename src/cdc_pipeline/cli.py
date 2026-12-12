"""Command line entry point: `uv run cdc <command>`."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path

from cdc_pipeline import connect
from cdc_pipeline.cdc import consumer
from cdc_pipeline.cdc.delta_sink import DeltaSink
from cdc_pipeline.config import PROJECT_ROOT, Settings, load_settings
from cdc_pipeline.downstream import checks, queries
from cdc_pipeline.downstream.lake import open_lake
from cdc_pipeline.source import datasets, olist, postgres
from cdc_pipeline.source.download import download_all
from cdc_pipeline.source.replay import build_changes, count_out_of_order

Handler = Callable[[argparse.Namespace, Settings], None]

MIGRATIONS_DIR = PROJECT_ROOT / "sql" / "migrations"
# Only orders placed from this date are replayed, so every update has its insert.
REPLAY_ORIGIN = datetime(2017, 1, 1)
# The demo applies the schema change when the replay reaches this date.
SCHEMA_CHANGE_AT = datetime(2017, 4, 1)
BASELINE_FILE = PROJECT_ROOT / "docs" / "results" / "baseline_before_schema_change.json"


def _show_config(_: argparse.Namespace, settings: Settings) -> None:
    """Print the resolved settings (the password is masked)."""
    for field, value in vars(settings).items():
        shown = "***" if "password" in field else value
        print(f"{field:26} {shown}")


def _download(_: argparse.Namespace, settings: Settings) -> None:
    print(f"Downloading Olist CSVs into {settings.data_dir}")
    download_all(settings.data_dir, settings.mirror_url)


def _migrate(args: argparse.Namespace, settings: Settings) -> None:
    with postgres.connect(settings.conninfo()) as conn:
        applied = postgres.migrate(conn, MIGRATIONS_DIR, args.target)
    print("Applied: " + ", ".join(applied) if applied else "Schema already up to date")


def _replay(args: argparse.Namespace, settings: Settings) -> None:
    data = settings.data_dir
    customers = olist.read_customers(data / datasets.CUSTOMERS.filename)
    orders = olist.read_orders(data / datasets.ORDERS.filename)

    with postgres.connect(settings.conninfo()) as conn:
        # The app only writes review scores once the column exists (migration 002).
        schema_v2 = postgres.has_column(conn, "orders", "review_score")
        reviews = olist.read_reviews(data / datasets.REVIEWS.filename) if schema_v2 else None
        changes = build_changes(orders, customers, reviews, REPLAY_ORIGIN, args.start, args.end)
        print(
            f"Replaying {len(changes):,} changes from {args.start:%Y-%m-%d} to {args.end:%Y-%m-%d}"
            f" (schema v{2 if schema_v2 else 1})"
        )
        print(
            f"  Olist has {count_out_of_order(orders):,} orders with lifecycle steps out of"
            " order; their change times are clamped so status never moves backwards"
        )
        stats = postgres.apply_changes(conn, changes)
    print(f"  {stats.written:,} rows written, {stats.unchanged:,} skipped (no real change)")


def _register_connector(_: argparse.Namespace, settings: Settings) -> None:
    connect.register_connector(settings)
    print(f"Connector {connect.CONNECTOR_NAME} is running at {settings.connect_url}")


def _consume(args: argparse.Namespace, settings: Settings) -> None:
    sink = DeltaSink(settings.lake_dir)
    print(f"Consuming {consumer.TOPIC_PATTERN} into {settings.lake_dir}")
    stats = consumer.run(settings, sink, args.batch_size, args.idle_timeout)
    print(
        f"Done: {sum(stats.events.values()):,} events in {stats.batches} batches, "
        f"{stats.versions:,} versions written, {stats.skipped:,} skipped as already applied"
    )
    for name, count in sorted(stats.events.items()):
        print(f"  {name:12} {count:,}")


def _query(args: argparse.Namespace, settings: Settings) -> None:
    if args.name is None:
        for query in queries.QUERIES:
            print(f"  {query.name:30} {query.description}")
        return
    query = queries.get_query(args.name)
    con = open_lake(settings.lake_dir)
    missing = queries.missing_requirements(con, query)
    if missing:
        print(f"{query.name} needs {', '.join(missing)}, which does not exist yet")
        return
    print(queries.format_table(queries.run_query(con, query, args.as_of)))


def _history(args: argparse.Namespace, settings: Settings) -> None:
    table = f"{args.table}_history"
    key = checks.HISTORY_KEYS[table]
    result = queries.row_history(open_lake(settings.lake_dir), table, key, args.key)
    if result.num_rows == 0:
        print(f"No history for {args.table} {args.key}")
        return
    print(queries.format_table(result))


def _check(args: argparse.Namespace, settings: Settings) -> None:
    con = open_lake(settings.lake_dir)
    report = checks.run_checks(con, args.as_of, args.baseline)
    for name in report.passed:
        print(f"  pass  {name}")
    for name in report.skipped:
        print(f"  skip  {name}")
    for name in report.failed:
        print(f"  FAIL  {name}")
    if not report.ok:
        raise SystemExit(1)


def _baseline(args: argparse.Namespace, settings: Settings) -> None:
    checks.save_baseline(open_lake(settings.lake_dir), args.as_of, args.out)
    print(f"Saved status as of {args.as_of:%Y-%m-%d} to {args.out}")


def _date(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%d")


def build_parser() -> argparse.ArgumentParser:
    """Define the sub-commands. Each one stores its handler in `args.handler`."""
    parser = argparse.ArgumentParser(prog="cdc", description=__doc__)
    commands = parser.add_subparsers(required=True, metavar="command")

    show = commands.add_parser("show-config", help="print the resolved settings")
    show.set_defaults(handler=_show_config)

    download = commands.add_parser("download", help="download the Olist CSVs")
    download.set_defaults(handler=_download)

    migrate = commands.add_parser("migrate", help="apply source schema migrations")
    migrate.add_argument("--target", type=int, help="stop at this version (default: all)")
    migrate.set_defaults(handler=_migrate)

    replay = commands.add_parser("replay", help="replay Olist orders into the source database")
    replay.add_argument("--start", type=_date, default=REPLAY_ORIGIN, help="YYYY-MM-DD")
    replay.add_argument("--end", type=_date, required=True, help="YYYY-MM-DD (exclusive)")
    replay.set_defaults(handler=_replay)

    register = commands.add_parser("register-connector", help="start the Debezium connector")
    register.set_defaults(handler=_register_connector)

    consume = commands.add_parser("consume", help="stream Kafka changes into Delta SCD2 tables")
    consume.add_argument("--batch-size", type=int, default=5000, help="messages per batch")
    consume.add_argument(
        "--idle-timeout", type=float, help="stop after this many seconds without messages"
    )
    consume.set_defaults(handler=_consume)

    query = commands.add_parser("query", help="run a downstream query (no name: list them)")
    query.add_argument("name", nargs="?", help="query name, e.g. status_durations")
    query.add_argument("--as-of", type=_date, default=SCHEMA_CHANGE_AT, help="YYYY-MM-DD")
    query.set_defaults(handler=_query)

    history = commands.add_parser("history", help="show every version of one row")
    history.add_argument("table", choices=["orders", "customers"])
    history.add_argument("key", help="order_id or customer_unique_id")
    history.set_defaults(handler=_history)

    check = commands.add_parser("check", help="check SCD2 invariants and query contracts")
    check.add_argument("--as-of", type=_date, default=SCHEMA_CHANGE_AT, help="YYYY-MM-DD")
    check.add_argument("--baseline", type=Path, help="baseline JSON saved before the change")
    check.set_defaults(handler=_check)

    baseline = commands.add_parser("baseline", help="save point-in-time status counts")
    baseline.add_argument("--as-of", type=_date, default=SCHEMA_CHANGE_AT, help="YYYY-MM-DD")
    baseline.add_argument("--out", type=Path, default=BASELINE_FILE)
    baseline.set_defaults(handler=_baseline)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    """Parse arguments and run the chosen command."""
    args = build_parser().parse_args(argv)
    handler: Handler = args.handler
    handler(args, load_settings())


if __name__ == "__main__":
    main()
