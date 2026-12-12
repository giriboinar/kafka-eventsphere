"""Unit tests: producer retry logic + idempotent producer configuration."""

from unittest import mock

import pytest

from producers.base_producer import EventSphereProducer, publish_with_retries


class FakeFuture:
    def __init__(self, result=None, exc=None):
        self._result = result
        self._exc = exc

    def get(self, timeout=None):
        if self._exc is not None:
            raise self._exc
        return self._result


@pytest.mark.unit
def test_publish_retries_then_succeeds():
    producer = mock.Mock()
    producer.send.side_effect = [
        FakeFuture(exc=RuntimeError("boom 1")),
        FakeFuture(exc=RuntimeError("boom 2")),
        FakeFuture(result="metadata-ok"),
    ]
    sleeps = []
    result = publish_with_retries(producer, "orders", "k1", {"a": 1},
                                  max_attempts=3, backoff_base=0.1,
                                  sleep=sleeps.append)
    assert result == "metadata-ok"
    assert producer.send.call_count == 3
    assert sleeps == [0.1, 0.2]  # exponential backoff: base * 2**attempt


@pytest.mark.unit
def test_publish_exhausts_retries_and_raises_last_error():
    producer = mock.Mock()
    producer.send.return_value = FakeFuture(exc=RuntimeError("always down"))
    with pytest.raises(RuntimeError, match="always down"):
        publish_with_retries(producer, "orders", "k1", {"a": 1},
                             max_attempts=3, backoff_base=0.01, sleep=lambda _: None)
    assert producer.send.call_count == 3


@pytest.mark.unit
def test_event_sphere_producer_uses_idempotent_config():
    with mock.patch("producers.base_producer.KafkaProducer") as mock_cls:
        EventSphereProducer(bootstrap_servers="localhost:9092")
    _, kwargs = mock_cls.call_args
    assert kwargs["acks"] == "all"
    assert kwargs["enable_idempotence"] is True
    assert kwargs["retries"] == 5
    assert kwargs["max_in_flight_requests_per_connection"] == 5
    assert kwargs["bootstrap_servers"] == "localhost:9092"


@pytest.mark.unit
def test_send_async_registers_callbacks():
    with mock.patch("producers.base_producer.KafkaProducer") as mock_cls:
        producer = EventSphereProducer(bootstrap_servers="localhost:9092")
    future = mock.Mock()
    producer.producer.send.return_value = future
    producer.send_async("orders", "k1", {"a": 1})
    producer.producer.send.assert_called_once()
    future.add_callback.assert_called_once()
    future.add_errback.assert_called_once()
