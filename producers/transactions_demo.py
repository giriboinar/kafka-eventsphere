"""Transactional producer demo (exactly-once *within* the transaction).

Demonstrates Kafka transactions with kafka-python:
  1. A transaction that commits: its messages become visible to
     read_committed consumers.
  2. A transaction that aborts: its messages are NEVER visible to
     read_committed consumers (they remain in the log, marked aborted).

Run:  python -m producers.transactions_demo [--count N]
Verify with a read_committed console consumer (see docs/PRODUCER_GUIDE.md).
Requires a broker with transaction support (default KRaft config is fine).
"""

import argparse
import logging
import random
import sys

from kafka import KafkaProducer

from .common import bootstrap_servers as resolve_bootstrap, json_serializer
from .generators import generate_event

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("eventsphere.transactions")


def run_demo(bootstrap_servers=None, count=3, seed=7):
    bootstrap = resolve_bootstrap(bootstrap_servers)
    rng = random.Random(seed)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        client_id="eventsphere-tx-demo",
        transactional_id="eventsphere-tx-demo-1",
        acks="all",
        enable_idempotence=True,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=json_serializer,
    )
    producer.init_transactions()
    committed_keys = []
    aborted_keys = []
    try:
        # --- Transaction 1: COMMIT ---
        producer.begin_transaction()
        for seq in range(count):
            event = generate_event("order", rng, 1000 + seq)
            producer.send("orders", key=event["order_id"], value=event)
            committed_keys.append(event["order_id"])
        producer.commit_transaction()
        print(f"COMMITTED transaction: {count} order(s), keys={committed_keys}")

        # --- Transaction 2: ABORT ---
        producer.begin_transaction()
        for seq in range(count):
            event = generate_event("order", rng, 2000 + seq)
            producer.send("orders", key=event["order_id"], value=event)
            aborted_keys.append(event["order_id"])
        producer.abort_transaction()
        print(f"ABORTED transaction: {count} order(s), keys={aborted_keys} "
              "(invisible to read_committed consumers)")
    finally:
        producer.close()
    return {"committed": committed_keys, "aborted": aborted_keys}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Kafka transactions demo.")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--count", type=int, default=3)
    args = parser.parse_args(argv)
    run_demo(args.bootstrap_servers, count=args.count)
    return 0


if __name__ == "__main__":
    sys.exit(main())
