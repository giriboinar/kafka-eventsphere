"""Unit tests: retry/DLQ routing + consumer validation functions."""

from types import SimpleNamespace
from unittest import mock

import pytest

from consumers.order_consumer import process_order_event
from consumers.payment_consumer import process_payment_event
from consumers.retry_dlq import (
    MAX_RETRIES, consume_with_retry, get_retry_count, route_failure,
    with_retry_count)


def make_record(topic="orders", key="ORD-1", value=None, headers=None):
    return SimpleNamespace(topic=topic, key=key, value=value or {},
                           headers=headers or [], partition=0, offset=0)


def make_producer():
    producer = mock.Mock()
    future = mock.Mock()
    future.get.return_value = "sent"
    producer.send.return_value = future
    return producer


@pytest.mark.unit
def test_retry_count_header_defaults_to_zero():
    assert get_retry_count([]) == 0
    assert get_retry_count(None) == 0
    assert get_retry_count([("other", b"1")]) == 0


@pytest.mark.unit
def test_with_retry_count_replaces_existing_header():
    headers = with_retry_count([("retry-count", b"1"), ("x", b"y")], 2)
    assert get_retry_count(headers) == 2
    assert ("x", b"y") in headers
    assert sum(1 for k, _ in headers if k == "retry-count") == 1


@pytest.mark.unit
def test_first_failure_goes_to_retry_topic():
    producer = make_producer()
    dest = route_failure(producer, make_record(), ValueError("bad"))
    assert dest == "orders-retry"
    _, kwargs = producer.send.call_args
    assert get_retry_count(kwargs["headers"]) == 1
    assert any(k == "error" for k, _ in kwargs["headers"])


@pytest.mark.unit
def test_exhausted_retries_go_to_dlq():
    producer = make_producer()
    record = make_record(headers=[("retry-count", b"2")])
    dest = route_failure(producer, record, ValueError("still bad"))
    assert dest == "orders-dlq"
    _, kwargs = producer.send.call_args
    assert get_retry_count(kwargs["headers"]) == 3


@pytest.mark.unit
def test_unknown_topic_falls_back_to_suffixed_names():
    producer = make_producer()
    dest = route_failure(producer, make_record(topic="widgets"), ValueError("x"))
    assert dest == "widgets-retry"


@pytest.mark.unit
def test_retry_topic_record_routes_back_to_same_retry_topic():
    """A failure on orders-retry must NOT create orders-retry-retry."""
    producer = make_producer()
    record = make_record(topic="orders-retry", headers=[("retry-count", b"1")])
    dest = route_failure(producer, record, ValueError("again"))
    assert dest == "orders-retry"


@pytest.mark.unit
def test_max_retries_constant_is_three():
    assert MAX_RETRIES == 3


@pytest.mark.unit
def test_process_order_event_accepts_valid_order():
    summary = process_order_event({
        "order_id": "ORD-1", "customer_id": "CUST-1",
        "total_amount": 150.0, "currency": "INR"})
    assert "ORD-1" in summary


@pytest.mark.unit
def test_process_order_event_rejects_poison_and_bad_totals():
    with pytest.raises(ValueError):
        process_order_event({"event_type": "POISON", "order_id": "ORD-1",
                             "customer_id": "CUST-1", "total_amount": 5})
    with pytest.raises(ValueError):
        process_order_event({"order_id": "ORD-1", "customer_id": "CUST-1"})
    with pytest.raises(ValueError):
        process_order_event({"order_id": "ORD-1", "customer_id": "CUST-1",
                             "total_amount": -10})
    with pytest.raises(ValueError):
        process_order_event({"_deserialization_error": True, "_raw": "garbage"})


@pytest.mark.unit
def test_process_payment_event_rejects_missing_amount():
    with pytest.raises(ValueError):
        process_payment_event({"payment_id": "PAY-1", "customer_id": "CUST-1"})


@pytest.mark.unit
def test_consume_with_retry_counts_and_commits():
    consumer = mock.Mock()
    good = make_record(value={"order_id": "ORD-1", "customer_id": "CUST-1",
                              "total_amount": 10})
    consumer.poll.side_effect = [
        {mock.Mock(): [good]},
        {},
    ]
    dlq_producer = make_producer()
    processed, failed = consume_with_retry(
        consumer, dlq_producer, lambda r: "ok", max_messages=1)
    assert (processed, failed) == (1, 0)
    assert consumer.commit.called


@pytest.mark.unit
def test_consume_with_retry_routes_failures_to_dlq_producer():
    consumer = mock.Mock()
    bad = make_record(value={"event_type": "POISON"})
    consumer.poll.side_effect = [{mock.Mock(): [bad]}, {}]
    dlq_producer = make_producer()

    def boom(record):
        raise ValueError("poison")

    processed, failed = consume_with_retry(
        consumer, dlq_producer, boom, max_messages=1)
    assert (processed, failed) == (0, 1)
    assert dlq_producer.send.called
