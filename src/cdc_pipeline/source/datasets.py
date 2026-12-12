"""The three Olist CSV files the replay uses, pinned by SHA-256.

Olist is a public Brazilian e-commerce dataset (about 99,000 orders, 2016 to 2018),
published on Kaggle under CC BY-NC-SA 4.0. The checksums pin the exact files, so a
changed mirror is caught at download time instead of silently shifting the results.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class RawFile:
    """One source CSV and its expected checksum."""

    filename: str
    sha256: str


CUSTOMERS = RawFile(
    "olist_customers_dataset.csv",
    "983a422239e1712ded753b3bf9ecf47dc73f144d306029dcfa99e70a226883d2",
)
ORDERS = RawFile(
    "olist_orders_dataset.csv",
    "8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf",
)
REVIEWS = RawFile(
    "olist_order_reviews_dataset.csv",
    "0dff69f6fed33a13648020198ea94d7ae12afbdd4904186c6cd904e27a3e1ccd",
)

RAW_FILES: tuple[RawFile, ...] = (CUSTOMERS, ORDERS, REVIEWS)
