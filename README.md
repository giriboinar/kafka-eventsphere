# Kafka EventSphere

A complete, hands-on Apache Kafka project: producers, consumers,
stream processing, schemas, connectors, monitoring, and tests — built
and verified against a **real single-node KRaft broker** (Kafka 3.8.0).
Free and open source only; no paid cloud, no credentials anywhere.

> **Honesty note (12 Dec 2026).** Everything in `VERIFICATION.md` was
> actually run and observed in the build environment. Docker Compose
> files were YAML-validated only — Docker was not available, so no
> container was ever started. Schema Registry and Kafka Connect were
> not run live. The Java Kafka Streams module compiled with `javac`
> against the Kafka 3.8.0 jars, but `mvn compile` could not reach
> Maven Central through the sandbox egress proxy. See
> `VERIFICATION.md` for the full evidence log.

## Kafka ante enti? (తెలుగులో సింపుల్‌గా)

Kafka అంటే పెద్ద మెసేజ్‌లను నమ్మకంగా పంపే ఒక సిస్టమ్. ఒక app
(producer) ఒక మెసేజ్‌ని ఒక topic లో పెడుతుంది. ఇంకో app (consumer)
ఆ topic నుంచి ఆ మెసేజ్‌ని చదువుతుంది. Producer, consumer ఒకే సమయంలో
ఉండాల్సిన అవసరం లేదు — Kafka మెసేజ్‌లను డిస్క్‌లో ఉంచుతుంది. అందుకే
Kafka ని order, payment లాంటి ముఖ్యమైన డేటా కోసం వాడతారు.

## What is inside

| Area | Contents |
|---|---|
| `producers/` | Idempotent producer (acks=all), realistic event generators, transactional producer demo |
| `consumers/` | Order/payment/inventory/notification consumers, retry + DLQ routing (3 retries, then DLQ) |
| `stream-processing/` | Python stream app (filter + 60s tumbling windows) and a Java Kafka Streams module |
| `schemas/` | Avro v1/v2 (backward-compatible evolution) + JSON Schemas, registry client with local fallback |
| `connectors/` | Kafka Connect file source/sink JSON configs |
| `infrastructure/` | KRaft properties for 3 brokers, `create-topics.sh`, `healthcheck.sh` |
| `monitoring/` | Prometheus config + alerts, Grafana dashboards, Python metrics exporter |
| `scripts/` | `demo.sh`, `verify-setup.sh`, `reset.sh`, failure demo |
| `tests/` | 42 unit tests (mocked) + 4 integration tests against the real broker |
| `docs/` | Basics, producer/consumer guides, troubleshooting, 40+ interview Q&As, real-time scenarios |

## Topics

Main: `customers`, `payments`, `orders`, `inventory`.
Derived: `orders-enriched`, `payments-aggregated`.
Retry: `orders-retry`, `payments-retry`, `inventory-retry`.
Dead-letter: `orders-dlq`, `payments-dlq`, `customers-dlq`, `inventory-dlq`.

All topics: 3 partitions. Replication factor 3 in the Compose stack,
1 on a single local broker (a single broker cannot host 3 replicas).

## Quick start (local, no Docker)

```bash
# 1. Install JDK 17 + Kafka 3.8.0 (see docs/PROJECT_SETUP.md)
# 2. Start a single-node KRaft broker on localhost:9092
# 3. Create the virtualenv and install deps
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

# 4. Create topics (single broker: RF=1)
PARTITIONS=3 REPLICATION_FACTOR=1 ./infrastructure/create-topics.sh

# 5. Produce 50 events, then consume them
make produce COUNT=50
make consume-orders

# 6. Run the checks
make check && make test
BOOTSTRAP_SERVERS=localhost:9092 make test-integration
```

Real output from the verification run (12 Dec 2026):

```
produced=50 failed=0
orders: processed=12 failed=0 group=eventsphere-orders
payments: processed=13 failed=0 group=eventsphere-payments
46 passed, 238 warnings in 25.89s
```

## Docker Compose (3 brokers)

```bash
docker compose up -d            # 3 KRaft brokers, Schema Registry,
                                # Connect, kafbat-ui, exporter, Prometheus, Grafana
docker compose -f docker-compose.yml -f docker-compose.single.yml up -d
                                # 1-broker laptop profile
```

## Key design decisions

- **Idempotent producer + `acks=all`** everywhere: no duplicate
  writes on retry, no lost writes on leader failure.
- **Manual offset commits** for order/payment consumers: a record is
  committed only after it is processed.
- **Retry with headers, not timestamps**: `retry-count` header,
  3 attempts, then the dead-letter topic. DLQ records keep
  `source-topic` (original topic), `error`, and `retry-count` headers.
- **Key-based ordering**: order events keyed by `order_id`, payments
  by `customer_id`; the stream app preserves the key.
- **Schemas evolve, never break**: Avro v2 adds optional fields with
  defaults, so v1 producers keep working with v2 consumers.

## Tests

```bash
make test               # unit tests, no broker needed
make test-integration   # against a live broker on localhost:9092
```

## License

MIT — free to use, learn from, and modify.
