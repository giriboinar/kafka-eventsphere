"""Retry + Dead Letter Queue (DLQ) routing logic.

Flow for a record that fails processing:
  attempt 1 fails  -> produce to <topic>-retry with header retry-count=1
  retry consumer (or the same consumer, if subscribed) fails again
                  -> retry-count=2, then 3
  retry-count reaches MAX_RETRIES -> produce to <topic>-dlq with headers
  describing the error. The DLQ record is NEVER auto-retried.

Headers are the Kafka-native way to carry this metadata: the payload is
left untouched so the original poison message can be inspected later.
"""

import json
import logging
import time

from kafka import KafkaProducer

from producers.common import bootstrap_servers as resolve_bootstrap, json_serializer

log = logging.getLogger("eventsphere.retry_dlq")

MAX_RETRIES = 3
RETRY_COUNT_HEADER = "retry-count"
ERROR_HEADER = "error"
SOURCE_TOPIC_HEADER = "source-topic"

RETRY_TOPICS = {
    "orders": "orders-retry",
    "payments": "payments-retry",
    "inventory": "inventory-retry",
}

DLQ_TOPICS = {
    "orders": "orders-dlq",
    "payments": "payments-dlq",
    "customers": "customers-dlq",
    "inventory": "inventory-dlq",
}


def get_retry_count(headers):
    """Read the retry-count header (list of (key, bytes) tuples). Returns 0 if absent."""
    for key, value in headers or []:
        if key == RETRY_COUNT_HEADER:
            try:
                return int(value.decode("utf-8"))
            except (ValueError, AttributeError):
                return 0
    return 0


def with_retry_count(headers, count):
    """Return a new header list with retry-count set to ``count``."""
    headers = [(k, v) for (k, v) in (headers or []) if k != RETRY_COUNT_HEADER]
    headers.append((RETRY_COUNT_HEADER, str(count).encode("utf-8")))
    return headers


def route_failure(producer, record, error, max_retries=MAX_RETRIES,
                  retry_topics=None, dlq_topics=None):
    """Route one failed record to its retry topic or its DLQ topic.

    ``record`` needs .topic, .key, .value and .headers (kafka-python
    ConsumerRecord shape; unit tests use a small stub with the same attrs).
    Returns the destination topic name. The send is synchronous so the
    caller knows the poison message is safely stored before committing.
    """
    retry_topics = RETRY_TOPICS if retry_topics is None else retry_topics
    dlq_topics = DLQ_TOPICS if dlq_topics is None else dlq_topics
    # A record read back from a retry topic belongs to its base topic:
    # failing it again must return it to the SAME retry topic (with a
    # higher count) or to the DLQ — never to "<topic>-retry-retry".
    base_topic = record.topic[:-len("-retry")] if record.topic.endswith("-retry") else record.topic
    retry_count = get_retry_count(record.headers)
    headers = with_retry_count(record.headers, retry_count + 1)
    headers.append((ERROR_HEADER, str(error)[:500].encode("utf-8")))
    # Keep the ORIGINAL source topic across hops: set it only on the
    # first failure, so the DLQ record still names where the poison
    # message first arrived.
    if not any(k == SOURCE_TOPIC_HEADER for k, _ in (record.headers or [])):
        headers.append((SOURCE_TOPIC_HEADER, record.topic.encode("utf-8")))

    if retry_count + 1 >= max_retries:
        dest = dlq_topics.get(base_topic, f"{base_topic}-dlq")
    else:
        dest = retry_topics.get(base_topic, f"{base_topic}-retry")

    producer.send(dest, key=record.key, value=record.value, headers=headers).get(timeout=30)
    log.warning("routed failed record topic=%s key=%s retry=%s -> %s error=%s",
                record.topic, record.key, retry_count + 1, dest, error)
    return dest


def make_dlq_producer(bootstrap_servers=None):
    return KafkaProducer(
        bootstrap_servers=resolve_bootstrap(bootstrap_servers),
        acks="all",
        enable_idempotence=True,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else (k or b""),
        value_serializer=lambda v: (
            bytes(v) if isinstance(v, (bytes, bytearray))
            else v.encode("utf-8") if isinstance(v, str)
            else json.dumps(v, default=str).encode("utf-8")
        ),
    )


def consume_with_retry(consumer, dlq_producer, process_fn, max_messages=None,
                       commit_mode="manual", poll_timeout_ms=1000,
                       max_retries=MAX_RETRIES, retry_topics=None, dlq_topics=None):
    """Poll loop: process each record; failures go to retry/DLQ topics.

    process_fn(record) -> summary string, or raise on failure.
    Returns (processed, failed) counts. Manual commit (default) commits
    only after the whole batch is handled; auto commit leaves commits to
    the client. Runs until max_messages is reached (None = forever).
    ``retry_topics``/``dlq_topics`` override the default topic maps
    (used by tests with dedicated topics).
    """
    processed = 0
    failed = 0
    empty_streak = 0
    try:
        while max_messages is None or processed + failed < max_messages:
            batch = consumer.poll(timeout_ms=poll_timeout_ms, max_records=100)
            if not batch:
                # Empty polls are normal during rebalance and when the
                # topic is idle. Only give up after several in a row
                # (bounded runs); unbounded runs wait forever.
                empty_streak += 1
                if max_messages is not None and empty_streak >= 5:
                    break
                time.sleep(0.5)
                continue
            empty_streak = 0
            for _part, records in batch.items():
                for record in records:
                    try:
                        summary = process_fn(record)
                        processed += 1
                        log.info("processed %s", summary)
                    except Exception as exc:  # noqa: BLE001 - poison goes to retry/DLQ
                        failed += 1
                        route_failure(dlq_producer, record, exc, max_retries=max_retries,
                                      retry_topics=retry_topics, dlq_topics=dlq_topics)
            if commit_mode == "manual":
                consumer.commit()
    finally:
        try:
            if commit_mode == "manual":
                consumer.commit()
        except Exception:  # noqa: BLE001 - best effort on shutdown
            pass
    return processed, failed
