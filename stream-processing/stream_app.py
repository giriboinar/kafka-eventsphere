"""Kafka EventSphere — Python stream-processing app.

Reads ``orders`` and ``payments`` with ONE consumer (group
``eventsphere-streams``) and produces two derived streams:

1. orders -> filter total_amount > threshold -> ``orders-enriched``
   (adds ``high_value: true``; key preserved = order_id, so per-key
   ordering is kept end to end).
2. payments -> 60s tumbling windows per customer_id (event time) ->
   ``payments-aggregated`` (sum + count per window; key = customer_id).

Ordering guarantee: all records for one key go to one partition, and a
single consumer processes partitions in offset order, so per-key order
is preserved. Aggregation state lives in memory (dict); a restart loses
open windows — this is a teaching implementation, not a production
state store (see docs/REAL_TIME_SCENARIOS.md and the Java module for
the durable Kafka Streams version).

Run:  python stream-processing/stream_app.py [--max-messages 100]
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

# Allow running as a plain script from any cwd: repo root on sys.path.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from consumers.common import make_consumer  # noqa: E402
from producers.common import bootstrap_servers as resolve_bootstrap  # noqa: E402
from kafka import KafkaProducer  # noqa: E402
from producers.common import json_serializer  # noqa: E402

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.stream_app")

DEFAULT_THRESHOLD = 1000.0
DEFAULT_WINDOW_SECONDS = 60


def parse_event_time(event):
    """Parse an event's ISO-8601 timestamp to epoch seconds (UTC)."""
    ts = event.get("timestamp")
    if not ts:
        return time.time()
    if isinstance(ts, (int, float)):
        return float(ts)
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def is_high_value_order(event, threshold=DEFAULT_THRESHOLD):
    """True when an order event's total_amount exceeds the threshold."""
    try:
        return float(event.get("total_amount", 0)) > threshold
    except (TypeError, ValueError):
        return False


def window_start(epoch_seconds, window_seconds=DEFAULT_WINDOW_SECONDS):
    """Start (epoch) of the tumbling window containing this timestamp."""
    return int(epoch_seconds // window_seconds) * window_seconds


def window_end(start, window_seconds=DEFAULT_WINDOW_SECONDS):
    return start + window_seconds


def aggregate_payments(events, window_seconds=DEFAULT_WINDOW_SECONDS):
    """Aggregate payment events -> {(customer_id, window_start): {total, count}}.

    Pure function (unit-tested). ``events`` are payment dicts with
    ``customer_id``, ``amount`` and ``timestamp``.
    """
    totals = {}
    for event in events:
        key = (event["customer_id"], window_start(parse_event_time(event), window_seconds))
        bucket = totals.setdefault(key, {"total_amount": 0.0, "count": 0})
        bucket["total_amount"] = round(bucket["total_amount"] + float(event["amount"]), 2)
        bucket["count"] += 1
    return totals


def enrich_order(event, threshold=DEFAULT_THRESHOLD):
    """Return the enriched copy of a high-value order event."""
    enriched = dict(event)
    enriched["high_value"] = True
    enriched["enrichment"] = f"total_amount > {threshold}"
    return enriched


class PaymentAggregator:
    """In-memory tumbling-window aggregation with flush-on-watermark."""

    def __init__(self, window_seconds=DEFAULT_WINDOW_SECONDS):
        self.window_seconds = window_seconds
        self.buckets = {}
        self.max_event_time = 0.0

    def add(self, event):
        start = window_start(parse_event_time(event), self.window_seconds)
        self.max_event_time = max(self.max_event_time, parse_event_time(event))
        bucket = self.buckets.setdefault(
            (event["customer_id"], start), {"total_amount": 0.0, "count": 0})
        bucket["total_amount"] = round(bucket["total_amount"] + float(event["amount"]), 2)
        bucket["count"] += 1

    def due_windows(self):
        """Windows fully behind the watermark (event time moved past them)."""
        current_start = window_start(self.max_event_time, self.window_seconds)
        return [k for k in self.buckets if window_end(k[1], self.window_seconds) <= current_start]

    def flush(self, keys=None):
        """Pop and return aggregate records for the given (or all) windows."""
        keys = list(self.buckets) if keys is None else keys
        out = []
        for key in keys:
            bucket = self.buckets.pop(key)
            customer_id, start = key
            out.append({
                "customer_id": customer_id,
                "window_start": datetime.fromtimestamp(start, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
                "window_end": datetime.fromtimestamp(window_end(start, self.window_seconds), tz=timezone.utc).isoformat().replace("+00:00", "Z"),
                "total_amount": bucket["total_amount"],
                "payment_count": bucket["count"],
            })
        return out


def run(bootstrap_servers=None, threshold=DEFAULT_THRESHOLD,
        window_seconds=DEFAULT_WINDOW_SECONDS, max_messages=None):
    consumer = make_consumer(
        ["orders", "payments"], "eventsphere-streams",
        bootstrap_servers=resolve_bootstrap(bootstrap_servers),
        auto_commit=False)
    producer = KafkaProducer(
        bootstrap_servers=resolve_bootstrap(bootstrap_servers),
        acks="all", enable_idempotence=True,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=json_serializer,
    )
    aggregator = PaymentAggregator(window_seconds)
    seen = 0
    enriched = 0
    empty_streak = 0
    try:
        while max_messages is None or seen < max_messages:
            batch = consumer.poll(timeout_ms=1000, max_records=100)
            if not batch:
                # Empty polls are normal during rebalance; only give up
                # after several in a row (bounded runs).
                empty_streak += 1
                if max_messages is not None and empty_streak >= 5:
                    break
                time.sleep(0.5)
                continue
            empty_streak = 0
            for _part, records in batch.items():
                for record in records:
                    seen += 1
                    event = record.value or {}
                    log.info("stream in topic=%s partition=%s offset=%s key=%s",
                             record.topic, record.partition, record.offset, record.key)
                    if record.topic == "orders" and is_high_value_order(event, threshold):
                        producer.send("orders-enriched", key=record.key,
                                      value=enrich_order(event, threshold))
                        enriched += 1
                    elif record.topic == "payments":
                        aggregator.add(event)
                    for agg in aggregator.flush(aggregator.due_windows()):
                        producer.send("payments-aggregated", key=agg["customer_id"], value=agg)
                        log.info("aggregated %s", agg)
            consumer.commit()
        # Final flush: emit every open window before exit.
        for agg in aggregator.flush():
            producer.send("payments-aggregated", key=agg["customer_id"], value=agg)
        producer.flush()
        consumer.commit()
    finally:
        producer.close()
        consumer.close()
    print(f"stream: seen={seen} enriched={enriched}")
    return {"seen": seen, "enriched": enriched}


def main(argv=None):
    parser = argparse.ArgumentParser(description="EventSphere stream-processing app.")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    parser.add_argument("--window-seconds", type=int, default=DEFAULT_WINDOW_SECONDS)
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)
    run(args.bootstrap_servers, args.threshold, args.window_seconds, args.max_messages)
    return 0


if __name__ == "__main__":
    sys.exit(main())
