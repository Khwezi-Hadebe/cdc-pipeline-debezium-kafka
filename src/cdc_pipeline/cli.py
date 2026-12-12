"""Command line entry point: `uv run cdc <command>`."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from datetime import datetime

from cdc_pipeline import connect
from cdc_pipeline.cdc import consumer
from cdc_pipeline.cdc.delta_sink import DeltaSink
from cdc_pipeline.config import PROJECT_ROOT, Settings, load_settings
from cdc_pipeline.source import datasets, olist, postgres
from cdc_pipeline.source.download import download_all
from cdc_pipeline.source.replay import build_changes, count_out_of_order

Handler = Callable[[argparse.Namespace, Settings], None]

MIGRATIONS_DIR = PROJECT_ROOT / "sql" / "migrations"
# Only orders placed from this date are replayed, so every update has its insert.
REPLAY_ORIGIN = datetime(2017, 1, 1)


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
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    """Parse arguments and run the chosen command."""
    args = build_parser().parse_args(argv)
    handler: Handler = args.handler
    handler(args, load_settings())


if __name__ == "__main__":
    main()
