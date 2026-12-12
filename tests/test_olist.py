from datetime import datetime
from pathlib import Path

from cdc_pipeline.source.olist import parse_timestamp, read_customers, read_orders, read_reviews


def write(path: Path, text: str) -> Path:
    path.write_text(text.strip() + "\n", encoding="utf-8")
    return path


def test_parse_timestamp_handles_empty_cells() -> None:
    assert parse_timestamp("2017-10-02 10:56:33") == datetime(2017, 10, 2, 10, 56, 33)
    assert parse_timestamp("") is None


def test_read_orders_keeps_missing_steps_as_none(tmp_path: Path) -> None:
    csv = write(
        tmp_path / "orders.csv",
        """
"order_id","customer_id","order_status","order_purchase_timestamp","order_approved_at","order_delivered_carrier_date","order_delivered_customer_date","order_estimated_delivery_date"
o1,c1,canceled,2017-10-02 10:56:33,,,,2017-10-18 00:00:00
""",
    )

    [order] = read_orders(csv)

    assert order.status == "canceled"
    assert order.approved_at is None
    assert order.estimated_delivery_at == datetime(2017, 10, 18)


def test_read_customers_is_keyed_by_per_order_id(tmp_path: Path) -> None:
    csv = write(
        tmp_path / "customers.csv",
        """
"customer_id","customer_unique_id","customer_zip_code_prefix","customer_city","customer_state"
"c1","p1","01310",sao paulo,SP
"c2","p1","20040",rio de janeiro,RJ
""",
    )

    customers = read_customers(csv)

    assert customers["c2"].unique_id == "p1"
    assert customers["c1"].zip_code_prefix == "01310"  # leading zero kept


def test_read_reviews_skips_unanswered(tmp_path: Path) -> None:
    csv = write(
        tmp_path / "reviews.csv",
        """
"review_id","order_id","review_score","review_comment_title","review_comment_message","review_creation_date","review_answer_timestamp"
r1,o1,4,,,2018-01-18 00:00:00,2018-01-18 21:46:59
r2,o2,5,,,2018-01-18 00:00:00,
""",
    )

    [review] = read_reviews(csv)

    assert (review.order_id, review.score) == ("o1", 4)
