"""Turn Olist orders into the sequence of database changes a shop's app would have made.

Olist publishes each order as one row with a timestamp per lifecycle step. An
operational database would have seen those steps as separate writes: insert the order
when it is placed, then update it when payment is approved, when the carrier collects
it and when it is delivered. This module rebuilds that sequence so the source database
changes in a realistic order, and Debezium has real updates to capture.

Everything here is pure (no I/O), so it is easy to test.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from cdc_pipeline.source.olist import Customer, Order, Review

# Primary key column of each source table.
TABLE_KEYS: Mapping[str, str] = {"customers": "customer_unique_id", "orders": "order_id"}

# When Olist's final status is not one the timestamps explain (canceled, unavailable,
# invoiced, processing), the dataset does not say when it was set. I place it one hour
# after the last known step, and say so in the README.
FINAL_STATUS_DELAY = timedelta(hours=1)


@dataclass(frozen=True)
class Change:
    """One write to the source database.

    `upsert=True` inserts the full row or updates it if the key exists; `upsert=False`
    updates only the given columns of an existing row.
    """

    at: datetime
    table: str
    key: str
    values: Mapping[str, object]
    upsert: bool

    @property
    def key_column(self) -> str:
        return TABLE_KEYS[self.table]


def customer_change(customer: Customer, at: datetime) -> Change:
    """Upsert the customer's current address. Repeat buyers who moved produce an update."""
    return Change(
        at=at,
        table="customers",
        key=customer.unique_id,
        values={
            "zip_code_prefix": customer.zip_code_prefix,
            "city": customer.city,
            "state": customer.state,
        },
        upsert=True,
    )


def order_changes(order: Order, customer: Customer) -> list[Change]:
    """The writes for one order, in time order.

    Olist has some steps out of order (for example a carrier pickup logged before the
    payment approval). Each step's time is clamped to be no earlier than the step before
    it, so the status never moves backwards.
    """
    at = order.purchased_at
    changes = [
        customer_change(customer, at),
        Change(
            at=at,
            table="orders",
            key=order.order_id,
            values={
                "customer_unique_id": customer.unique_id,
                "status": "created",
                "purchased_at": order.purchased_at,
                "estimated_delivery_at": order.estimated_delivery_at,
            },
            upsert=True,
        ),
    ]

    status = "created"
    steps = (
        ("approved", "approved_at", order.approved_at),
        ("shipped", "shipped_at", order.shipped_at),
        ("delivered", "delivered_at", order.delivered_at),
    )
    for step_status, column, step_at in steps:
        if step_at is None:
            continue
        at = max(at, step_at)
        status = step_status
        changes.append(_order_update(order.order_id, at, {"status": status, column: step_at}))

    if order.status != status:
        changes.append(
            _order_update(order.order_id, at + FINAL_STATUS_DELAY, {"status": order.status})
        )
    return changes


def review_change(review: Review, order: Order) -> Change:
    """Record the review score on the order. Needs the `review_score` column (migration 002)."""
    at = max(review.answered_at, order.purchased_at)
    return _order_update(review.order_id, at, {"review_score": review.score})


def _order_update(order_id: str, at: datetime, values: Mapping[str, object]) -> Change:
    return Change(at=at, table="orders", key=order_id, values=values, upsert=False)


def build_changes(
    orders: Iterable[Order],
    customers: Mapping[str, Customer],
    reviews: Iterable[Review] | None,
    origin: datetime,
    start: datetime,
    end: datetime,
) -> list[Change]:
    """All changes with `start <= at < end`, sorted by time.

    Only orders placed on or after `origin` take part, so a replay that starts at
    `origin` never updates an order it has not inserted. Pass `reviews=None` while the
    source table has no `review_score` column yet.
    """
    included = {o.order_id: o for o in orders if origin <= o.purchased_at < end}

    changes: list[Change] = []
    for order in included.values():
        changes.extend(order_changes(order, customers[order.customer_id]))
    for review in reviews or ():
        if review.order_id in included:
            changes.append(review_change(review, included[review.order_id]))

    in_window = [change for change in changes if start <= change.at < end]
    # sort() is stable, so changes at the same instant keep their order
    # (customer before order, insert before update).
    in_window.sort(key=lambda change: change.at)
    return in_window


def count_out_of_order(orders: Sequence[Order]) -> int:
    """How many orders have a lifecycle step logged before the step it follows."""

    def steps(order: Order) -> list[datetime]:
        times = [order.purchased_at, order.approved_at, order.shipped_at, order.delivered_at]
        return [t for t in times if t is not None]

    return sum(1 for o in orders if steps(o) != sorted(steps(o)))
