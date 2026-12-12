from datetime import datetime

from cdc_pipeline.source.olist import Customer, Order, Review
from cdc_pipeline.source.replay import (
    FINAL_STATUS_DELAY,
    build_changes,
    count_out_of_order,
    order_changes,
)

ORIGIN = datetime(2017, 1, 1)
CUSTOMER = Customer("c1", "person-1", "01310", "sao paulo", "SP")


def make_order(
    order_id: str = "o1",
    status: str = "delivered",
    purchased: str = "2017-01-02 10:00:00",
    approved: str | None = "2017-01-02 11:00:00",
    shipped: str | None = "2017-01-04 09:00:00",
    delivered: str | None = "2017-01-10 15:00:00",
) -> Order:
    def ts(value: str | None) -> datetime | None:
        return datetime.fromisoformat(value) if value else None

    return Order(
        order_id=order_id,
        customer_id="c1",
        status=status,
        purchased_at=datetime.fromisoformat(purchased),
        approved_at=ts(approved),
        shipped_at=ts(shipped),
        delivered_at=ts(delivered),
        estimated_delivery_at=datetime(2017, 1, 20),
    )


def test_delivered_order_becomes_insert_then_three_updates() -> None:
    changes = order_changes(make_order(), CUSTOMER)

    assert [(c.table, c.upsert) for c in changes] == [
        ("customers", True),
        ("orders", True),
        ("orders", False),
        ("orders", False),
        ("orders", False),
    ]
    assert [c.values["status"] for c in changes[1:]] == [
        "created",
        "approved",
        "shipped",
        "delivered",
    ]
    assert changes[-1].values["delivered_at"] == datetime(2017, 1, 10, 15)


def test_canceled_order_gets_a_final_status_after_its_last_step() -> None:
    order = make_order(status="canceled", shipped=None, delivered=None)

    final = order_changes(order, CUSTOMER)[-1]

    assert final.values == {"status": "canceled"}
    assert final.at == datetime(2017, 1, 2, 11) + FINAL_STATUS_DELAY


def test_out_of_order_steps_are_clamped_so_time_never_goes_backwards() -> None:
    # Carrier pickup logged before payment approval, as happens in Olist.
    order = make_order(approved="2017-01-03 12:00:00", shipped="2017-01-03 08:00:00")

    changes = order_changes(order, CUSTOMER)
    times = [c.at for c in changes]

    assert times == sorted(times)
    shipped = changes[3]
    assert shipped.at == datetime(2017, 1, 3, 12)  # clamped
    assert shipped.values["shipped_at"] == datetime(2017, 1, 3, 8)  # source value kept
    assert count_out_of_order([order, make_order()]) == 1


def test_window_keeps_only_changes_inside_it_and_sorts_by_time() -> None:
    early = make_order("early")
    late = make_order(
        "late",
        status="created",
        purchased="2017-01-09 10:00:00",
        approved=None,
        shipped=None,
        delivered=None,
    )
    customers = {"c1": CUSTOMER}

    changes = build_changes(
        [late, early], customers, None, ORIGIN, datetime(2017, 1, 5), datetime(2017, 2, 1)
    )

    assert [c.at for c in changes] == sorted(c.at for c in changes)
    assert {(c.key, c.values.get("status")) for c in changes if c.table == "orders"} == {
        ("early", "delivered"),
        ("late", "created"),
    }


def test_orders_before_origin_are_never_replayed() -> None:
    old = make_order("old", purchased="2016-12-30 10:00:00")

    changes = build_changes([old], {"c1": CUSTOMER}, None, ORIGIN, ORIGIN, datetime(2018, 1, 1))

    assert changes == []


def test_reviews_are_included_only_when_passed() -> None:
    order = make_order()
    review = Review("o1", 4, datetime(2017, 1, 12, 9))
    args = ({"c1": CUSTOMER}, ORIGIN, ORIGIN, datetime(2017, 2, 1))

    without = build_changes([order], args[0], None, *args[1:])
    with_reviews = build_changes([order], args[0], [review], *args[1:])

    assert len(with_reviews) == len(without) + 1
    assert with_reviews[-1].values == {"review_score": 4}
