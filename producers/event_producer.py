"""EventSphere producer CLI.

Sends realistic JSON events to Kafka. Examples:

    # 50 mixed events across the 4 main topics, 10/second
    python -m producers.event_producer --count 50 --rate 10

    # 20 order events only, reproducible stream
    python -m producers.event_producer --event-type order --count 20 --seed 42

    # One topic override (key = the event's natural key field)
    python -m producers.event_producer --event-type payment --topic payments --count 5
"""

import argparse
import logging
import random
import sys
import time

from .base_producer import EventSphereProducer
from .common import bootstrap_servers as resolve_bootstrap
from .generators import GENERATORS, KEY_FIELDS, TOPICS, generate_event

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Produce EventSphere demo events.")
    parser.add_argument("--bootstrap-servers", default=None,
                        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or localhost:9092)")
    parser.add_argument("--event-type", choices=list(GENERATORS) + ["mixed"],
                        default="mixed", help="Event type to generate (default: mixed)")
    parser.add_argument("--topic", default=None,
                        help="Override the destination topic (default: per-type topic)")
    parser.add_argument("--count", type=int, default=50, help="Number of events (default: 50)")
    parser.add_argument("--rate", type=float, default=10,
                        help="Events per second, 0 = as fast as possible (default: 10)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random seed for a reproducible stream")
    args = parser.parse_args(argv)

    rng = random.Random(args.seed)
    types = list(GENERATORS) if args.event_type == "mixed" else [args.event_type]
    producer = EventSphereProducer(
        bootstrap_servers=resolve_bootstrap(args.bootstrap_servers))
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    sent = 0
    try:
        for seq in range(args.count):
            event_type = types[seq % len(types)] if args.event_type == "mixed" else args.event_type
            event = generate_event(event_type, rng, seq)
            topic = args.topic or TOPICS[event_type]
            key = str(event[KEY_FIELDS[event_type]])
            producer.send_sync(topic, key=key, value=event)
            sent += 1
            if interval:
                time.sleep(interval)
    finally:
        producer.close()
    print(f"produced={sent} failed={producer.failed} bootstrap={resolve_bootstrap(args.bootstrap_servers)}")
    return 0 if producer.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
