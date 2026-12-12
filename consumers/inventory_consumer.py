"""Inventory consumer — group ``eventsphere-inventory`` (manual commits).

Subscribes to ``inventory`` AND ``inventory-retry``; failures route to
``inventory-dlq`` after retries. See docs/CONSUMER_GUIDE.md.

Run:  python -m consumers.inventory_consumer [--max-messages 20]
"""

import argparse
import logging
import sys

from .common import make_consumer, resolve_bootstrap_servers as resolve_bootstrap
from .retry_dlq import consume_with_retry, make_dlq_producer

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.inventory_consumer")


def process_inventory_event(event):
    """Validate + 'process' one inventory event. Raises ValueError on poison."""
    if not isinstance(event, dict):
        raise ValueError(f"inventory event is not a JSON object: {event!r}")
    if event.get("_deserialization_error"):
        raise ValueError(f"malformed inventory payload: {event.get('_raw', '')[:200]}")
    if event.get("event_type") == "POISON":
        raise ValueError("explicit poison marker (event_type=POISON)")
    for field in ("product_id", "quantity_change", "stock_level"):
        if field not in event:
            raise ValueError(f"inventory event missing required field: {field}")
    if not isinstance(event["quantity_change"], int):
        raise ValueError(f"quantity_change invalid: {event['quantity_change']!r}")
    return (f"product={event['product_id']} warehouse={event.get('warehouse')} "
            f"change={event['quantity_change']} stock={event['stock_level']}")


def process_record(record):
    summary = process_inventory_event(record.value)
    log.info("topic=%s partition=%s offset=%s key=%s %s",
             record.topic, record.partition, record.offset, record.key, summary)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Consume inventory events with retry/DLQ handling.")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--group", default="eventsphere-inventory")
    parser.add_argument("--commit-mode", choices=["manual", "auto"], default="manual")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)

    consumer = make_consumer(["inventory", "inventory-retry"], args.group,
                             bootstrap_servers=resolve_bootstrap(args.bootstrap_servers),
                             auto_commit=(args.commit_mode == "auto"))
    dlq_producer = make_dlq_producer(resolve_bootstrap(args.bootstrap_servers))
    try:
        processed, failed = consume_with_retry(
            consumer, dlq_producer, process_record,
            max_messages=args.max_messages, commit_mode=args.commit_mode)
        print(f"inventory: processed={processed} failed={failed} group={args.group}")
        return 0
    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    sys.exit(main())
