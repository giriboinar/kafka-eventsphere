"""Notification fan-out consumer — group ``eventsphere-notifications``.

AUTO-COMMIT demo: this consumer only logs events (it never fails), so
automatic offset commits are acceptable here. Run TWO instances at once
with the same group id to watch Kafka split the partitions between them
(load balancing). See docs/CONSUMER_GUIDE.md.

Run:  python -m consumers.notification_consumer [--max-messages 20]
"""

import argparse
import logging
import sys

from .common import make_consumer, resolve_bootstrap_servers as resolve_bootstrap
from .retry_dlq import consume_with_retry, make_dlq_producer

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.notification_consumer")


def process_record(record):
    event = record.value or {}
    summary = (f"notify topic={record.topic} key={record.key} "
               f"event_type={event.get('event_type')} id={event.get('event_id')}")
    log.info("topic=%s partition=%s offset=%s %s",
             record.topic, record.partition, record.offset, summary)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Notification fan-out consumer (auto commit).")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--group", default="eventsphere-notifications")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)

    consumer = make_consumer(["orders", "payments"], args.group,
                             bootstrap_servers=resolve_bootstrap(args.bootstrap_servers),
                             auto_commit=True)
    dlq_producer = make_dlq_producer(resolve_bootstrap(args.bootstrap_servers))
    try:
        processed, failed = consume_with_retry(
            consumer, dlq_producer, process_record,
            max_messages=args.max_messages, commit_mode="auto")
        print(f"notifications: processed={processed} failed={failed} group={args.group}")
        return 0
    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    sys.exit(main())
