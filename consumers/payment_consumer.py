"""Payment consumer — group ``eventsphere-payments`` (manual commits by default).

Subscribes to ``payments`` AND ``payments-retry``; failures route to
``payments-dlq`` after retries. See docs/CONSUMER_GUIDE.md.

Run:  python -m consumers.payment_consumer [--max-messages 20]
"""

import argparse
import logging
import sys

from .common import make_consumer, resolve_bootstrap_servers as resolve_bootstrap
from .retry_dlq import consume_with_retry, make_dlq_producer

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.payment_consumer")


def process_payment_event(event):
    """Validate + 'process' one payment event. Raises ValueError on poison."""
    if not isinstance(event, dict):
        raise ValueError(f"payment event is not a JSON object: {event!r}")
    if event.get("_deserialization_error"):
        raise ValueError(f"malformed payment payload: {event.get('_raw', '')[:200]}")
    if event.get("event_type") == "POISON":
        raise ValueError("explicit poison marker (event_type=POISON)")
    for field in ("payment_id", "customer_id", "amount"):
        if field not in event:
            raise ValueError(f"payment missing required field: {field}")
    amount = event["amount"]
    if not isinstance(amount, (int, float)) or amount < 0:
        raise ValueError(f"payment amount invalid: {amount!r}")
    return (f"payment_id={event['payment_id']} customer={event['customer_id']} "
            f"amount={amount} {event.get('currency', 'INR')} "
            f"status={event.get('event_type')}")


def process_record(record):
    summary = process_payment_event(record.value)
    log.info("topic=%s partition=%s offset=%s key=%s %s",
             record.topic, record.partition, record.offset, record.key, summary)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Consume payments with retry/DLQ handling.")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--group", default="eventsphere-payments")
    parser.add_argument("--commit-mode", choices=["manual", "auto"], default="manual")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)

    consumer = make_consumer(["payments", "payments-retry"], args.group,
                             bootstrap_servers=resolve_bootstrap(args.bootstrap_servers),
                             auto_commit=(args.commit_mode == "auto"))
    dlq_producer = make_dlq_producer(resolve_bootstrap(args.bootstrap_servers))
    try:
        processed, failed = consume_with_retry(
            consumer, dlq_producer, process_record,
            max_messages=args.max_messages, commit_mode=args.commit_mode)
        print(f"payments: processed={processed} failed={failed} group={args.group}")
        return 0
    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    sys.exit(main())
