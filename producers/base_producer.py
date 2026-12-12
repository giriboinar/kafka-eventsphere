"""Idempotent, async Kafka producer with application-level retries.

Key settings (see docs/PRODUCER_GUIDE.md for the full explanation):
  acks=all                  leader waits for all in-sync replicas
  enable_idempotence=true   broker de-duplicates retries (PID + sequence)
  retries=5                 client retries transient failures
  max_in_flight_requests_per_connection=5  required bound when idempotent
"""

import logging
import time

from kafka import KafkaProducer

from .common import bootstrap_servers as resolve_bootstrap, json_serializer

log = logging.getLogger("eventsphere.producer")


class EventSphereProducer:
    """Thin wrapper around kafka-python's KafkaProducer."""

    def __init__(self, bootstrap_servers=None, client_id="eventsphere-producer",
                 retries=5, linger_ms=10):
        self.producer = KafkaProducer(
            bootstrap_servers=resolve_bootstrap(bootstrap_servers),
            client_id=client_id,
            acks="all",
            enable_idempotence=True,
            retries=retries,
            retry_backoff_ms=200,
            max_in_flight_requests_per_connection=5,
            delivery_timeout_ms=120000,
            linger_ms=linger_ms,
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            value_serializer=json_serializer,
        )
        self.sent = 0
        self.failed = 0

    def send_async(self, topic, key, value, on_success=None, on_error=None):
        """Send without blocking; callbacks fire on ack / permanent failure."""
        def _ok(metadata):
            self.sent += 1
            log.info("acked topic=%s partition=%s offset=%s key=%s",
                     metadata.topic, metadata.partition, metadata.offset, key)
            if on_success:
                on_success(metadata)

        def _err(exc):
            self.failed += 1
            log.error("send failed topic=%s key=%s error=%s", topic, key, exc)
            if on_error:
                on_error(exc)

        future = self.producer.send(topic, key=key, value=value)
        future.add_callback(_ok)
        future.add_errback(_err)
        return future

    def send_sync(self, topic, key, value, timeout=30):
        """Send and block until the broker acks (or raises)."""
        metadata = self.producer.send(topic, key=key, value=value).get(timeout=timeout)
        self.sent += 1
        return metadata

    def flush(self, timeout=None):
        self.producer.flush(timeout=timeout)

    def close(self, timeout=None):
        self.producer.flush(timeout=timeout)
        self.producer.close(timeout=timeout)


def publish_with_retries(producer, topic, key, value, max_attempts=3,
                         backoff_base=0.1, sleep=time.sleep, timeout=30):
    """Application-level retry around any producer with a .send() API.

    ``producer.send`` must return a future with ``.get(timeout)`` (this is
    what kafka-python returns, and what the unit tests mock). Sleeps grow
    exponentially: backoff_base * 2**attempt seconds. Raises the last
    exception if every attempt fails.
    """
    last_exc = None
    for attempt in range(max_attempts):
        try:
            future = producer.send(topic, key=key, value=value)
            return future.get(timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - retry, then re-raise last error
            last_exc = exc
            log.warning("publish attempt %s/%s failed topic=%s key=%s: %s",
                        attempt + 1, max_attempts, topic, key, exc)
            if attempt < max_attempts - 1:
                sleep(backoff_base * (2 ** attempt))
    raise last_exc
