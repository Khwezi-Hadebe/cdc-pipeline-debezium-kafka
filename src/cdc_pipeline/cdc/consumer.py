"""Kafka consumer loop: read Debezium topics in batches and write them to Delta.

Offsets are committed only after the batch is safely in Delta. If the process dies
between the Delta commit and the offset commit, Kafka redelivers the batch and the
sink skips the events it already has (by LSN), so a restart never duplicates history.
"""

from __future__ import annotations

import time
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field

from confluent_kafka import Consumer, KafkaError, Message

from cdc_pipeline.cdc.delta_sink import DeltaSink, WriteResult
from cdc_pipeline.cdc.events import ChangeEvent, parse_event
from cdc_pipeline.config import Settings

TOPIC_PATTERN = r"^shop\.public\..+"  # one topic per source table


@dataclass
class ConsumerStats:
    """Running totals, printed as the consumer goes."""

    batches: int = 0
    events: Counter[str] = field(default_factory=Counter)  # by "table op"
    versions: int = 0
    skipped: int = 0
    new_columns: list[str] = field(default_factory=list)

    def record(self, events: list[ChangeEvent], results: list[WriteResult]) -> None:
        self.batches += 1
        self.events.update(f"{e.table} {e.op}" for e in events)
        for result in results:
            self.versions += result.inserted
            self.skipped += result.skipped
            self.new_columns.extend(f"{result.table}.{c}" for c in result.new_columns)


def consumer_config(settings: Settings) -> dict[str, object]:
    """librdkafka settings: manual commits, start from the beginning on first run."""
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # Notice new tables' topics quickly (the default is five minutes).
        "topic.metadata.refresh.interval.ms": 5000,
    }


def group_by_table(events: list[ChangeEvent]) -> dict[str, list[ChangeEvent]]:
    """Split a batch into one list per source table, keeping arrival order."""
    grouped: dict[str, list[ChangeEvent]] = defaultdict(list)
    for event in events:
        grouped[event.table].append(event)
    return dict(grouped)


def parse_messages(messages: list[Message]) -> list[ChangeEvent]:
    """Parse a polled batch, raising on Kafka errors and skipping non-row messages."""
    events = []
    for message in messages:
        error = message.error()
        if error is not None:
            if error.code() == KafkaError._PARTITION_EOF:
                continue
            raise RuntimeError(f"Kafka error: {error}")
        event = parse_event(message.key(), message.value())
        if event is not None:
            events.append(event)
    return events


def run(
    settings: Settings,
    sink: DeltaSink,
    batch_size: int = 5000,
    idle_timeout_s: float | None = None,
    report: Callable[[str], None] = print,
) -> ConsumerStats:
    """Consume until stopped (Ctrl-C), or until no message arrives for `idle_timeout_s`."""
    consumer = Consumer(consumer_config(settings))
    consumer.subscribe([TOPIC_PATTERN])
    stats = ConsumerStats()
    last_message_at = time.monotonic()
    try:
        while True:
            messages = consumer.consume(num_messages=batch_size, timeout=1.0)
            if not messages:
                if (
                    idle_timeout_s is not None
                    and time.monotonic() - last_message_at > idle_timeout_s
                ):
                    report(f"No messages for {idle_timeout_s:.0f} s, stopping")
                    break
                continue
            last_message_at = time.monotonic()

            events = parse_messages(messages)
            results = [sink.write(table, batch) for table, batch in group_by_table(events).items()]
            consumer.commit(asynchronous=False)

            stats.record(events, results)
            for result in results:
                added = (
                    f", new columns: {', '.join(result.new_columns)}" if result.new_columns else ""
                )
                report(
                    f"batch {stats.batches}: {result.table} +{result.inserted} versions, "
                    f"{result.closed} closed, {result.skipped} skipped{added}"
                )
    except KeyboardInterrupt:
        report("Stopping")
    finally:
        consumer.close()
    return stats
