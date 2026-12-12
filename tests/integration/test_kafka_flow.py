"""Integration tests against a REAL local KRaft broker.

Run:  BOOTSTRAP_SERVERS=localhost:9092 pytest -m kafka -v
Requires: broker up, topics created (see infrastructure/create-topics.sh).

Isolation: every test uses a fresh consumer group id and a unique key
prefix, and filters consumed records by that prefix, so tests never
interfere with demo data or each other.
"""

import json
import os
import random
import time
import uuid

import pytest
from kafka import KafkaConsumer, TopicPartition

from consumers.common import make_consumer
from consumers.retry_dlq import consume_with_retry, make_dlq_producer
from consumers.order_consumer import process_record as process_order_record
from producers.base_producer import EventSphereProducer
from producers.generators import generate_event
from producers.transactions_demo import run_demo as run_tx_demo

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def _run_id():
    return uuid.uuid4().hex[:8]


def drain_matching(topics, group_id, key_prefix, timeout=30,
                   isolation_level="read_committed", expect_count=None):
    """Consume from ``topics`` (earliest) and return records whose key
    starts with ``key_prefix``. Commits offsets before closing. Stops
    early once ``expect_count`` distinct keys are seen (if given)."""
    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        isolation_level=isolation_level,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
    )
    found = []
    seen_keys = set()
    deadline = time.time() + timeout
    try:
        while time.time() < deadline:
            batch = consumer.poll(timeout_ms=1000, max_records=200)
            if batch:
                for _part, records in batch.items():
                    for record in records:
                        if record.key and record.key.startswith(key_prefix):
                            found.append(record)
                            seen_keys.add(record.key)
                try:
                    consumer.commit()
                except Exception:  # noqa: BLE001 - commit is best-effort here
                    pass
            if expect_count is not None and len(seen_keys) >= expect_count:
                break
            if expect_count is None and found and time.time() > deadline - 20:
                break
        return found
    finally:
        consumer.close()


@pytest.mark.kafka
def test_produce_and_consume_ten_orders_with_committed_offsets():
    run = _run_id()
    prefix = f"itest-{run}-"
    producer = EventSphereProducer(bootstrap_servers=BOOTSTRAP)
    keys = []
    try:
        for i in range(10):
            event = generate_event("order", random.Random(100 + i), i)
            key = prefix + event["order_id"]
            keys.append(key)
            producer.send_sync("orders", key=key, value=event)
    finally:
        producer.close()

    found = drain_matching(["orders"], f"itest-group-{run}", prefix,
                           timeout=30, expect_count=10)
    assert len({r.key for r in found}) == 10, f"expected 10 distinct keys, got {len(found)}"
    partitions_seen = {r.partition for r in found}

    # Offsets were committed by drain_matching: a new consumer in the same
    # group reads back a committed position (not None) for every partition
    # that held test records.
    consumer = make_consumer(["orders"], f"itest-group-{run}",
                             bootstrap_servers=BOOTSTRAP, auto_commit=False)
    try:
        consumer.poll(timeout_ms=5000, max_records=1)
        assert consumer.assignment(), "consumer got no assignment"
        for partition in sorted(partitions_seen):
            committed = consumer.committed(TopicPartition("orders", partition))
            assert committed is not None, f"partition {partition} has no committed offset"
    finally:
        consumer.close()


@pytest.mark.kafka
def test_poison_message_lands_in_dlq_after_retries():
    """Hermetic DLQ test: dedicated topics, so no shared-topic history leaks in."""
    from kafka.admin import KafkaAdminClient, NewTopic

    run = _run_id()
    base = f"itest-dlq-{run}"
    main_topic, retry_topic, dlq_topic = base, f"{base}-retry", f"{base}-dlq"
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    try:
        admin.create_topics([
            NewTopic(main_topic, num_partitions=1, replication_factor=1),
            NewTopic(retry_topic, num_partitions=1, replication_factor=1),
            NewTopic(dlq_topic, num_partitions=1, replication_factor=1),
        ])
        # Wait until the topics are visible in metadata.
        deadline = time.time() + 20
        while time.time() < deadline:
            if {main_topic, retry_topic, dlq_topic} <= set(admin.list_topics()):
                break
            time.sleep(0.5)

        key = f"{base}-ORD-POISON-1"
        poison = {
            "event_id": "poison-1", "event_type": "POISON",
            "order_id": "ORD-POISON-1", "customer_id": "CUST-1",
            "total_amount": 10.0, "currency": "INR",
            "channel": "web", "timestamp": "2026-12-12T00:00:00Z",
        }
        producer = EventSphereProducer(bootstrap_servers=BOOTSTRAP)
        try:
            producer.send_sync(main_topic, key=key, value=poison)
        finally:
            producer.close()

        # Real consumer loop on the dedicated topics: 3 attempts
        # (main -> retry -> retry -> DLQ).
        consumer = make_consumer([main_topic, retry_topic], f"itest-dlq-{run}",
                                 bootstrap_servers=BOOTSTRAP, auto_commit=False)
        dlq_producer = make_dlq_producer(BOOTSTRAP)
        try:
            processed, failed = consume_with_retry(
                consumer, dlq_producer, process_order_record,
                max_messages=3, commit_mode="manual",
                retry_topics={base: retry_topic}, dlq_topics={base: dlq_topic})
        finally:
            consumer.close()
            dlq_producer.close()
        assert (processed, failed) == (0, 3)

        dlq_records = drain_matching([dlq_topic], f"itest-dlq-check-{run}", key,
                                     timeout=30, expect_count=1)
        assert len(dlq_records) == 1, f"expected 1 DLQ record, got {len(dlq_records)}"
        headers = {k: v.decode("utf-8") for k, v in (dlq_records[0].headers or [])}
        assert headers.get("retry-count") == "3"
        assert "poison" in headers.get("error", "").lower()
        assert headers.get("source-topic") == main_topic
    finally:
        try:
            admin.delete_topics([main_topic, retry_topic, dlq_topic])
        except Exception:  # noqa: BLE001 - best-effort cleanup
            pass
        admin.close()


@pytest.mark.kafka
def test_idempotent_producer_config_against_live_broker():
    producer = EventSphereProducer(bootstrap_servers=BOOTSTRAP)
    try:
        assert producer.producer.config["enable_idempotence"] is True
        # kafka-python normalises acks="all" to -1 in the live config.
        assert producer.producer.config["acks"] == -1
    finally:
        producer.close()


@pytest.mark.kafka
def test_transactions_commit_visible_abort_hidden():
    result = run_tx_demo(bootstrap_servers=BOOTSTRAP, count=2, seed=99)
    committed = result["committed"]
    aborted = result["aborted"]
    assert len(committed) == 2 and len(aborted) == 2

    # read_committed: committed keys visible, aborted keys invisible.
    seen = drain_matching(["orders"], f"itest-tx-{_run_id()}", "ORD-",
                          timeout=30)
    seen_keys = {r.key for r in seen}
    for key in committed:
        assert key in seen_keys, f"committed key {key} not visible"
    for key in aborted:
        assert key not in seen_keys, f"aborted key {key} leaked to read_committed"
