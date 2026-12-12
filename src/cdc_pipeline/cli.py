"""Command line entry point: `uv run cdc <command>`."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence

from cdc_pipeline.config import Settings, load_settings

Handler = Callable[[argparse.Namespace, Settings], None]


def _show_config(_: argparse.Namespace, settings: Settings) -> None:
    """Print the resolved settings (the password is masked)."""
    for field, value in vars(settings).items():
        shown = "***" if "password" in field else value
        print(f"{field:26} {shown}")


def build_parser() -> argparse.ArgumentParser:
    """Define the sub-commands. Each one stores its handler in `args.handler`."""
    parser = argparse.ArgumentParser(prog="cdc", description=__doc__)
    commands = parser.add_subparsers(required=True, metavar="command")

    show = commands.add_parser("show-config", help="print the resolved settings")
    show.set_defaults(handler=_show_config)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    """Parse arguments and run the chosen command."""
    args = build_parser().parse_args(argv)
    handler: Handler = args.handler
    handler(args, load_settings())


if __name__ == "__main__":
    main()
