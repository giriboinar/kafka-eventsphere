"""Order consumer — group ``eventsphere-orders`` (manual commits by default).

Subscribes to ``orders`` AND ``orders-retry`` so a failed order is
reprocessed by the same logic until it exhausts retries and lands in
``orders-dlq``. See docs/CONSUMER_GUIDE.md.

Run:  python -m consumers.order_consumer [--max-messages 20]
"""

import argparse
import logging
import sys

from .common import make_consumer, resolve_bootstrap_servers as resolve_bootstrap
from .retry_dlq import consume_with_retry, make_dlq_producer

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.order_consumer")


def process_order_event(event):
    """Validate + 'process' one order event. Raises ValueError on poison."""
    if not isinstance(event, dict):
        raise ValueError(f"order event is not a JSON object: {event!r}")
    if event.get("_deserialization_error"):
        raise ValueError(f"malformed order payload: {event.get('_raw', '')[:200]}")
    if event.get("event_type") == "POISON":
        raise ValueError("explicit poison marker (event_type=POISON)")
    for field in ("order_id", "customer_id", "total_amount"):
        if field not in event:
            raise ValueError(f"order missing required field: {field}")
    total = event["total_amount"]
    if not isinstance(total, (int, float)) or total <= 0:
        raise ValueError(f"order total_amount invalid: {total!r}")
    return (f"order_id={event['order_id']} customer={event['customer_id']} "
            f"total={total} {event.get('currency', 'INR')}")


def process_record(record):
    summary = process_order_event(record.value)
    log.info("topic=%s partition=%s offset=%s key=%s %s",
             record.topic, record.partition, record.offset, record.key, summary)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Consume orders with retry/DLQ handling.")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--group", default="eventsphere-orders")
    parser.add_argument("--commit-mode", choices=["manual", "auto"], default="manual")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)

    consumer = make_consumer(["orders", "orders-retry"], args.group,
                             bootstrap_servers=resolve_bootstrap(args.bootstrap_servers),
                             auto_commit=(args.commit_mode == "auto"))
    dlq_producer = make_dlq_producer(resolve_bootstrap(args.bootstrap_servers))
    try:
        processed, failed = consume_with_retry(
            consumer, dlq_producer, process_record,
            max_messages=args.max_messages, commit_mode=args.commit_mode)
        print(f"orders: processed={processed} failed={failed} group={args.group}")
        return 0
    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    sys.exit(main())
