"""Shared consumer helpers: config, group handling, offset commits."""

import os

from kafka import KafkaConsumer

from producers.common import json_deserializer


def resolve_bootstrap_servers(explicit=None):
    if explicit:
        return explicit
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def make_consumer(topics, group_id, bootstrap_servers=None, auto_commit=False,
                  isolation_level="read_committed", max_poll_records=100):
    """Build a KafkaConsumer.

    auto_commit=False (default) = MANUAL commits: the application calls
    consumer.commit() only after processing succeeds (at-least-once).
    auto_commit=True = the client commits every auto_commit_interval_ms.
    isolation_level='read_committed' hides aborted transaction records.
    """
    if isinstance(topics, str):
        topics = [topics]
    return KafkaConsumer(
        *topics,
        bootstrap_servers=resolve_bootstrap_servers(bootstrap_servers),
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=auto_commit,
        auto_commit_interval_ms=5000,
        isolation_level=isolation_level,
        max_poll_records=max_poll_records,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=json_deserializer,
    )
