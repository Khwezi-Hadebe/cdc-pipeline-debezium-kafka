from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pytest
from confluent_kafka import KafkaError

from cdc_pipeline.cdc.consumer import group_by_table, parse_messages
from tests.debezium import ORDER_COLUMNS, message

T1 = datetime(2017, 1, 2, 10)


@dataclass
class FakeMessage:
    """Just enough of confluent_kafka.Message for parse_messages."""

    raw_key: bytes | None = None
    raw_value: bytes | None = None
    err: KafkaError | None = None

    def error(self) -> KafkaError | None:
        return self.err

    def key(self) -> bytes | None:
        return self.raw_key

    def value(self) -> bytes | None:
        return self.raw_value


def fake(op: str, table: str, key: str, lsn: int) -> FakeMessage:
    columns = [(f"{table}_id", "string", None, False), *ORDER_COLUMNS[1:]]
    row = {f"{table}_id": key, "status": "x", "updated_at": T1}
    return FakeMessage(*message(op, row, lsn, columns, table=table))


def test_parse_skips_partition_eof_and_tombstones() -> None:
    messages: list[Any] = [
        fake("c", "orders", "o1", 1),
        FakeMessage(err=KafkaError(KafkaError._PARTITION_EOF)),
        FakeMessage(raw_key=b"{}", raw_value=None),
    ]

    events = parse_messages(messages)

    assert [e.key for e in events] == ["o1"]


def test_parse_raises_on_real_kafka_errors() -> None:
    with pytest.raises(RuntimeError, match="Kafka error"):
        parse_messages([FakeMessage(err=KafkaError(KafkaError._TRANSPORT))])  # type: ignore[list-item]


def test_group_by_table_keeps_arrival_order() -> None:
    events = parse_messages(
        [
            fake("c", "orders", "o1", 1),  # type: ignore[list-item]
            fake("c", "customers", "p1", 2),  # type: ignore[list-item]
            fake("u", "orders", "o1", 3),  # type: ignore[list-item]
        ]
    )

    grouped = group_by_table(events)

    assert list(grouped) == ["orders", "customers"]
    assert [e.lsn for e in grouped["orders"]] == [1, 3]
