"""Write the README results: query tables as Markdown and three charts.

Run after `make demo` with `make report`. Reads the Delta history through the same
downstream queries as `cdc query`, so the README shows exactly what the CLI returns.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import matplotlib.pyplot as plt
import pyarrow as pa
from matplotlib.axes import Axes
from matplotlib.figure import Figure

from cdc_pipeline.cli import SCHEMA_CHANGE_AT
from cdc_pipeline.config import PROJECT_ROOT, load_settings
from cdc_pipeline.downstream import theme
from cdc_pipeline.downstream.lake import open_lake
from cdc_pipeline.downstream.queries import QUERIES, run_query

RESULTS_DIR = PROJECT_ROOT / "docs" / "results"
IMAGES_DIR = PROJECT_ROOT / "docs" / "images"

OPEN_ORDERS_SQL = """
-- Orders open (approved or shipped, not yet delivered) at each week's start.
WITH weeks AS (
    SELECT unnest(generate_series(TIMESTAMPTZ '2017-01-08', TIMESTAMPTZ '2017-07-01',
                                  INTERVAL 7 DAY)) AS week
)
SELECT week, status, count(*) AS orders
FROM weeks
JOIN orders_history
  ON valid_from < week AND (valid_to IS NULL OR valid_to >= week)
WHERE status IN ('approved', 'shipped') AND NOT is_deleted
GROUP BY week, status
ORDER BY week, status
"""


def markdown_table(table: pa.Table) -> str:
    rows = table.to_pylist()
    header = "| " + " | ".join(table.column_names) + " |"
    rule = "| " + " | ".join("---" for _ in table.column_names) + " |"
    body = [
        "| " + " | ".join(f"{v:,}" if isinstance(v, int) else str(v) for v in r.values()) + " |"
        for r in rows
    ]
    return "\n".join([header, rule, *body])


def style(fig: Figure, ax: Axes, title: str, subtitle: str) -> None:
    plt.rcParams["font.family"] = theme.FONT_FAMILY
    fig.patch.set_facecolor(theme.BACKGROUND)
    ax.set_facecolor(theme.BACKGROUND)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(theme.MUTED)
    ax.tick_params(colors=theme.TEXT, labelsize=10)
    ax.grid(axis="x", color=theme.PANEL, linewidth=1)
    ax.set_axisbelow(True)
    fig.text(0.02, 0.95, title, fontsize=14, fontweight="bold", color=theme.TEXT)
    fig.text(0.02, 0.89, subtitle, fontsize=10, color=theme.MUTED)


def chart_reviews(table: pa.Table, path: Path) -> None:
    rows = sorted(table.to_pylist(), key=lambda r: r["avg_score"])
    fig, ax = plt.subplots(figsize=(8, 4.2))
    style(
        fig,
        ax,
        "Reviews left before delivery score much lower",
        "Average review score by the order's status when the review was first recorded",
    )
    labels = [f"{r['status_at_review']} ({r['reviews']:,})" for r in rows]
    colors = [theme.HIGHLIGHT if r["status_at_review"] == "shipped" else theme.BAR for r in rows]
    bars = ax.barh(labels, [r["avg_score"] for r in rows], color=colors, height=0.6)
    ax.bar_label(bars, fmt="%.2f", padding=4, color=theme.TEXT, fontsize=9)
    ax.set_xlim(0, 5)
    ax.set_xlabel("average score (1 to 5)", color=theme.MUTED)
    fig.subplots_adjust(left=0.24, top=0.82, bottom=0.14, right=0.95)
    fig.savefig(path, dpi=160, facecolor=fig.get_facecolor())
    plt.close(fig)


def chart_durations(table: pa.Table, path: Path) -> None:
    rows = table.to_pylist()
    fig, ax = plt.subplots(figsize=(8, 3.4))
    style(
        fig,
        ax,
        "Most of an order's life is spent in transit",
        "Median hours in each status, with the 90th percentile as a marker",
    )
    names = [r["status"] for r in rows]
    colors = [theme.HIGHLIGHT if n == "shipped" else theme.BAR for n in names]
    bars = ax.barh(names, [r["median_hours"] for r in rows], color=colors, height=0.55)
    ax.scatter([r["p90_hours"] for r in rows], names, marker="|", s=300, color=theme.MUTED)
    ax.bar_label(bars, fmt="%.0f h", padding=4, color=theme.TEXT, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlabel("hours", color=theme.MUTED)
    fig.subplots_adjust(left=0.14, top=0.78, bottom=0.18, right=0.95)
    fig.savefig(path, dpi=160, facecolor=fig.get_facecolor())
    plt.close(fig)


def chart_open_orders(table: pa.Table, path: Path, schema_change_at: datetime) -> None:
    rows = table.to_pylist()
    fig, ax = plt.subplots(figsize=(8, 3.8))
    style(
        fig,
        ax,
        "Point-in-time history keeps working across the schema change",
        "Orders approved or shipped but not yet delivered, at the start of each week",
    )
    for status, color in (("approved", theme.MUTED), ("shipped", theme.BAR)):
        points = [r for r in rows if r["status"] == status]
        ax.plot(
            [r["week"] for r in points],
            [r["orders"] for r in points],
            color=color,
            linewidth=2.2,
            label=status,
        )
    ax.axvline(schema_change_at, color=theme.HIGHLIGHT, linewidth=2, linestyle="--")
    ax.text(
        schema_change_at,
        ax.get_ylim()[1] * 0.92,
        "  review_score added",
        color=theme.HIGHLIGHT,
        fontsize=9,
    )
    ax.grid(axis="y", color=theme.PANEL, linewidth=1)
    ax.legend(frameon=False, labelcolor=theme.TEXT)
    fig.subplots_adjust(left=0.08, top=0.8, bottom=0.12, right=0.97)
    fig.savefig(path, dpi=160, facecolor=fig.get_facecolor())
    plt.close(fig)


def main() -> None:
    con = open_lake(load_settings().lake_dir)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    IMAGES_DIR.mkdir(parents=True, exist_ok=True)

    sections = ["# Query results\n", "Generated by `make report` from the Delta history.\n"]
    results = {}
    for query in QUERIES:
        results[query.name] = run_query(con, query, SCHEMA_CHANGE_AT)
        as_of = f" (as of {SCHEMA_CHANGE_AT:%Y-%m-%d})" if query.takes_as_of else ""
        sections.append(f"## {query.name}{as_of}\n\n{query.description}\n")
        sections.append(markdown_table(results[query.name]) + "\n")
    (RESULTS_DIR / "query_results.md").write_text("\n".join(sections))

    chart_reviews(results["reviews_by_status_at_review"], IMAGES_DIR / "reviews_by_status.png")
    chart_durations(results["status_durations"], IMAGES_DIR / "status_durations.png")
    open_orders = con.sql(OPEN_ORDERS_SQL).to_arrow_table()
    chart_open_orders(open_orders, IMAGES_DIR / "open_orders.png", SCHEMA_CHANGE_AT)
    print(f"Wrote {RESULTS_DIR / 'query_results.md'} and 3 charts in {IMAGES_DIR}")


if __name__ == "__main__":
    main()
