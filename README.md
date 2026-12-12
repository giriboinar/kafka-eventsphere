# Kafka EventSphere — Real-Time Event Streaming & Processing Platform

![Kafka EventSphere architecture](docs/architecture-diagram.svg)

A complete, hands-on Apache Kafka project: producers, consumers, stream processing, schemas, connectors, monitoring, and tests — built and verified against a **real single-node KRaft broker** (Kafka 3.8.0). Free and open source only; no paid cloud, no credentials anywhere.

## What this project is

EventSphere is a realistic event streaming platform. Python producers generate customer, payment, order, and inventory events and publish them to Kafka. Independent consumers in separate consumer groups process them. A stream-processing app filters and aggregates events in real time. Failed messages are retried three times and then parked in dead-letter topics. Schemas are versioned and validated. Prometheus and Grafana watch brokers, lag, throughput, and errors.

It is built to be **read, run, and broken**: every module is small, every configuration is explained in the docs, and every claim in this README was verified by actually running the code — the evidence log is [VERIFICATION.md](VERIFICATION.md).

## What is Kafka? (plain English)

Kafka is a distributed log for events. A **producer** appends a message (an event) to a **topic**. A **consumer** reads messages from a topic. Producers and consumers never need to be online at the same time — Kafka stores messages durably on disk, in order, per partition. That decoupling is why Kafka is used for orders, payments, and other data that must not be lost.

Key ideas this project demonstrates:

- **Topic** — a named stream of events, for example `orders`.
- **Partition** — a topic is split into partitions; each partition is an ordered log. More partitions means more parallelism.
- **Broker** — a Kafka server that stores partitions and serves clients. This project runs 3 brokers in Docker Compose, or 1 broker locally.
- **Replication** — each partition has copies on several brokers, so data survives a broker failure.
- **Offset** — the position of a consumer inside a partition. Committing offsets is how a consumer remembers where it stopped.
- **Consumer group** — consumers sharing a group id split a topic's partitions between them; each partition is read by exactly one group member.
- **KRaft** — modern Kafka coordination built into the brokers themselves. No ZooKeeper.
- **Dead-letter topic (DLQ)** — where messages go after all retries fail, so one bad message can never block the whole stream.

## The nine modules

| Module | What you build | Key files |
|---|---|---|
| 1. Infrastructure | 3 KRaft brokers in Docker Compose, topics, health checks, volumes | `docker-compose.yml`, `infrastructure/` |
| 2. Event producers | Async Python producers, realistic generators, retries, idempotence, transactions | `producers/` |
| 3. Consumers | Four consumer groups, manual/auto offset commits, failure handling | `consumers/` |
| 4. Real-time processing | Filter + transform + 60-second tumbling-window aggregation, key ordering | `stream-processing/` |
| 5. Reliability | Replication, retry topics, DLQ, at-least-once/at-most-once, idempotent producers, transactions | `consumers/retry_dlq.py`, `producers/transactions_demo.py` |
| 6. Schema management | Avro v1→v2 evolution, JSON Schema, Schema Registry client | `schemas/` |
| 7. Monitoring | Broker/lag/throughput/error dashboards, Prometheus alerts | `monitoring/` |
| 8. Testing | 42 unit tests + 4 integration tests against a real broker | `tests/` |
| 9. Documentation | Basics, guides, troubleshooting, 44 interview questions, scenarios | `docs/` |

## Topics

Main: `customers`, `payments`, `orders`, `inventory`.
Derived: `orders-enriched`, `payments-aggregated`.
Retry: `orders-retry`, `payments-retry`, `inventory-retry`.
Dead-letter: `orders-dlq`, `payments-dlq`, `customers-dlq`, `inventory-dlq`.

All topics: 3 partitions. Replication factor 3 in the Compose stack, 1 on a single local broker (one broker cannot host 3 replicas).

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

- **Idempotent producer + `acks=all`** everywhere: no duplicate writes on retry, no lost writes on leader failure.
- **Manual offset commits** for order/payment consumers: a record is committed only after it is processed.
- **Retry with headers, not timestamps**: `retry-count` header, 3 attempts, then the dead-letter topic. DLQ records keep `source-topic` (original topic), `error`, and `retry-count` headers.
- **Key-based ordering**: order events keyed by `order_id`, payments by `customer_id`; the stream app preserves the key.
- **Schemas evolve, never break**: Avro v2 adds optional fields with defaults, so v1 producers keep working with v2 consumers.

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
| `docs/` | Basics, producer/consumer guides, troubleshooting, 44 interview Q&As, real-time scenarios |

## Verification — what was actually run

See [VERIFICATION.md](VERIFICATION.md) for the full dated evidence log. Summary of the real run on 12 Dec 2026:

- Real single-node KRaft broker (Kafka 3.8.0) started; 13 topics created and described.
- Producer CLI: `produced=50 failed=0`; offsets confirmed with `kafka-get-offsets.sh`.
- Consumers: `kafka-consumer-groups.sh --describe` showed **lag 0** on all partitions.
- Transactions demo: 3 committed keys visible, 3 aborted keys hidden from `read_committed` readers.
- Stream app: `seen=28 enriched=14`; enriched and aggregated topics populated correctly.
- DLQ: poison records routed main → retry → retry → DLQ with `retry-count=3`; `orders-dlq` held 5 records.
- Metrics exporter: `/metrics` exposes `eventsphere_produced_total`, `consumed_total`, `dlq_total`.
- **46 tests passed** (42 unit + 4 integration).

> **Honesty note.** Docker Compose files were YAML-validated only — Docker was not available in the build environment, so no container was ever started. Schema Registry and Kafka Connect were not run live. The Java Kafka Streams module compiled with `javac` against the Kafka 3.8.0 jars, but `mvn compile` could not reach Maven Central through the sandbox egress proxy. One environment quirk is documented in `docs/TROUBLESHOOTING.md`: the broker needed `-Djava.net.preferIPv4Stack=true` because the sandbox routes IPv6 loopback to a gateway. All of this is recorded in `VERIFICATION.md` — nothing here is claimed without evidence.

## Tests

```bash
make test               # unit tests, no broker needed
make test-integration   # against a live broker on localhost:9092
```

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — components, data flow, failure handling.
- [docs/KAFKA_BASICS.md](docs/KAFKA_BASICS.md) — Kafka concepts from zero, with simple Telugu explanations.
- [docs/PRODUCER_GUIDE.md](docs/PRODUCER_GUIDE.md) — producers, idempotence, retries, transactions.
- [docs/CONSUMER_GUIDE.md](docs/CONSUMER_GUIDE.md) — groups, offsets, commits, DLQ.
- [docs/PROJECT_SETUP.md](docs/PROJECT_SETUP.md) — setup on any machine, step by step.
- [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) — real errors seen during the build and their fixes.
- [docs/REAL_TIME_SCENARIOS.md](docs/REAL_TIME_SCENARIOS.md) — end-to-end scenarios to try.
- [docs/INTERVIEW_QUESTIONS.md](docs/INTERVIEW_QUESTIONS.md) — 44 interview questions with answers.

## License

MIT — free to use, learn from, and modify.
