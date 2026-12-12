"""DLQ inspector — group ``eventsphere-dlq-inspectors``.

Reads the dead-letter topics and prints each poison message with its
headers (retry-count, error, source-topic) so failures can be diagnosed
and replayed by hand. It never routes anything further.

Run:  python -m consumers.dlq_consumer [--max-messages 10]
"""

import argparse
import logging
import sys
import time

from .common import make_consumer, resolve_bootstrap_servers as resolve_bootstrap

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.dlq_consumer")

DLQ_TOPICS = ["orders-dlq", "payments-dlq", "customers-dlq", "inventory-dlq"]


def main(argv=None):
    parser = argparse.ArgumentParser(description="Inspect dead-letter topics.")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--group", default="eventsphere-dlq-inspectors")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args(argv)

    consumer = make_consumer(DLQ_TOPICS, args.group,
                             bootstrap_servers=resolve_bootstrap(args.bootstrap_servers),
                             auto_commit=False)
    seen = 0
    empty_streak = 0
    try:
        while args.max_messages is None or seen < args.max_messages:
            batch = consumer.poll(timeout_ms=1000, max_records=100)
            if not batch:
                # Empty polls are normal during rebalance; give up only
                # after several in a row when a bound was requested.
                empty_streak += 1
                if args.max_messages is not None and empty_streak >= 5:
                    break
                time.sleep(0.5)
                continue
            empty_streak = 0
            for _part, records in batch.items():
                for record in records:
                    headers = {k: v.decode("utf-8", "replace") for k, v in (record.headers or [])}
                    log.warning("DLQ topic=%s partition=%s offset=%s key=%s headers=%s value=%s",
                                record.topic, record.partition, record.offset,
                                record.key, headers, record.value)
                    seen += 1
                    if args.max_messages is not None and seen >= args.max_messages:
                        break
            consumer.commit()
    finally:
        consumer.close()
    print(f"dlq: inspected={seen} group={args.group}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
