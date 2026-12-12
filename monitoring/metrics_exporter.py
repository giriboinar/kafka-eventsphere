"""EventSphere Prometheus metrics exporter.

Exposes application counters for Prometheus scraping on http://:8000/metrics:

  eventsphere_produced_total{topic}  events successfully produced
  eventsphere_consumed_total{topic, group}  events successfully consumed
  eventsphere_dlq_total{topic}       events routed to a DLQ topic

Counters start at 0. Application code increments them through the
module-level helpers (produced()/consumed()/dlq_routed()) — importing
this module is side-effect free, and the helpers are no-ops if
prometheus_client is unavailable.

Run:  python monitoring/metrics_exporter.py [--port 8000]
Check: curl -s localhost:8000/metrics | head
"""

import argparse
import sys
import time

try:
    from prometheus_client import Counter, start_http_server
except ImportError:  # pragma: no cover - handled for minimal installs
    Counter = None

if Counter is not None:
    PRODUCED = Counter("eventsphere_produced_total", "Events produced", ["topic"])
    CONSUMED = Counter("eventsphere_consumed_total", "Events consumed", ["topic", "group"])
    DLQ = Counter("eventsphere_dlq_total", "Events routed to DLQ", ["topic"])
else:  # pragma: no cover
    PRODUCED = CONSUMED = DLQ = None


def produced(topic, amount=1):
    if PRODUCED is not None:
        PRODUCED.labels(topic=topic).inc(amount)


def consumed(topic, group, amount=1):
    if CONSUMED is not None:
        CONSUMED.labels(topic=topic, group=group).inc(amount)


def dlq_routed(topic, amount=1):
    if DLQ is not None:
        DLQ.labels(topic=topic).inc(amount)


def main(argv=None):
    parser = argparse.ArgumentParser(description="EventSphere metrics exporter.")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)
    if Counter is None:
        print("prometheus_client is not installed; cannot serve metrics.", file=sys.stderr)
        return 1
    start_http_server(args.port)
    # Initialise the labelled series at 0 so /metrics shows them
    # before the first real event is observed.
    for topic in ("customers", "payments", "orders", "inventory",
                  "orders-enriched", "payments-aggregated"):
        produced(topic, 0)
        dlq_routed(topic, 0)
    for group in ("eventsphere-orders", "eventsphere-payments",
                  "eventsphere-inventory", "eventsphere-notifications",
                  "eventsphere-streams"):
        consumed("orders", group, 0)
    print(f"metrics exporter listening on :{args.port} (GET /metrics)", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
