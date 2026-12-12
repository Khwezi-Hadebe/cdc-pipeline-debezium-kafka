"""Read the Olist CSVs into small typed records.

Only the columns the replay needs are kept. Empty timestamp cells become None.
"""

from __future__ import annotations

import csv
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"


@dataclass(frozen=True)
class Customer:
    """One row of the customers file. `customer_id` is per order; `unique_id` is the person."""

    customer_id: str
    unique_id: str
    zip_code_prefix: str
    city: str
    state: str


@dataclass(frozen=True)
class Order:
    """One order and the timestamps of its lifecycle steps."""

    order_id: str
    customer_id: str
    status: str
    purchased_at: datetime
    approved_at: datetime | None
    shipped_at: datetime | None
    delivered_at: datetime | None
    estimated_delivery_at: datetime | None


@dataclass(frozen=True)
class Review:
    """A customer's review score and when they submitted it."""

    order_id: str
    score: int
    answered_at: datetime


def parse_timestamp(value: str) -> datetime | None:
    """Parse an Olist timestamp ('2017-10-02 10:56:33'); empty cells give None."""
    return datetime.strptime(value, TIMESTAMP_FORMAT) if value else None


def _rows(path: Path) -> Iterator[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def read_customers(path: Path) -> dict[str, Customer]:
    """Customers keyed by the per-order `customer_id`."""
    customers = (
        Customer(
            customer_id=row["customer_id"],
            unique_id=row["customer_unique_id"],
            zip_code_prefix=row["customer_zip_code_prefix"],
            city=row["customer_city"],
            state=row["customer_state"],
        )
        for row in _rows(path)
    )
    return {customer.customer_id: customer for customer in customers}


def read_orders(path: Path) -> list[Order]:
    """All orders. Every order has a purchase timestamp; the later steps may be empty."""
    orders: list[Order] = []
    for row in _rows(path):
        purchased_at = parse_timestamp(row["order_purchase_timestamp"])
        if purchased_at is None:
            continue
        orders.append(
            Order(
                order_id=row["order_id"],
                customer_id=row["customer_id"],
                status=row["order_status"],
                purchased_at=purchased_at,
                approved_at=parse_timestamp(row["order_approved_at"]),
                shipped_at=parse_timestamp(row["order_delivered_carrier_date"]),
                delivered_at=parse_timestamp(row["order_delivered_customer_date"]),
                estimated_delivery_at=parse_timestamp(row["order_estimated_delivery_date"]),
            )
        )
    return orders


def read_reviews(path: Path) -> list[Review]:
    """All reviews that have a score and an answer timestamp."""
    reviews: list[Review] = []
    for row in _rows(path):
        answered_at = parse_timestamp(row["review_answer_timestamp"])
        if answered_at is None or not row["review_score"]:
            continue
        reviews.append(Review(row["order_id"], int(row["review_score"]), answered_at))
    return reviews
