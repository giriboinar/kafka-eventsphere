# Architecture

## System overview

```
                  +----------------+
                  |  EventSphere   |
                  |  producers     |
                  |  (idempotent,  |
                  |   transactional)|
                  +-------+--------+
                          |  JSON events, key = order_id / customer_id
                          v
        +-----------------------------------------------+
        |  Apache Kafka 3.8.0  (KRaft, no ZooKeeper)    |
        |  topics: customers, payments, orders,        |
        |  inventory, orders-enriched,                 |
        |  payments-aggregated, *-retry, *-dlq        |
        +-----------------------------------------------+
          |            |             |            |
          v            v             v            v
   orders group  payments    inventory   notifications
   (manual       group       group       group (auto
    commit)                                 commit)
          |            |
          v            v
   retry topics -> 3 attempts -> DLQ topics
          |
          v
   stream app: orders -> filter (>1000) -> orders-enriched
               payments -> 60s windows -> payments-aggregated
```

## Components

### Broker layer

- **KRaft mode.** Kafka 3.8.0 without ZooKeeper: one combined
  broker+controller process per node, metadata stored in a KRaft
  quorum (`controller.quorum.voters`). The local verification used a
  single combined node (`listeners PLAINTEXT://:9092,
  CONTROLLER://:9093`, cluster id recorded in `VERIFICATION.md`).
- **Compose stack.** Three KRaft nodes, each with its own
  `server.properties` under `infrastructure/kraft/`, named volumes
  for data, healthchecks on the metadata quorum, and
  `default.replication.factor=3` / `min.insync.replicas=2` so topics
  survive one broker loss.
- **Single-broker profile.** `docker-compose.single.yml` reduces the
  stack to one node with RF 1. The local run used RF 1 because a
  single broker physically cannot place 3 replicas.

### Producer layer (`producers/`)

- `base_producer.py` — `EventSphereProducer`: `acks=all`,
  `enable_idempotence=true`, `retries=5`,
  `max_in_flight_requests_per_connection=5`, delivery timeout
  120s. `publish_with_retries` adds exponential backoff with jitter
  on top of the client's own retries.
- `generators.py` — deterministic (seeded) realistic events:
  customers, payments, orders, inventory. Timestamps are fixed to
  `2026-12-12T00:00:00Z` plus an index offset so test output is
  reproducible.
- `event_producer.py` — CLI: `--event-type`, `--topic`, `--count`,
  `--rate`, `--seed`. Rate limiting is a simple `sleep(1/rate)`.
- `transactions_demo.py` — one transactional producer that commits
  a batch and aborts a second batch, proving atomic visibility.

### Consumer layer (`consumers/`)

- `common.py` — `resolve_bootstrap_servers` (env/CLI, default
  `localhost:9092`) and `make_consumer` (manual/auto commit,
  `read_committed` isolation, `auto_offset_reset=earliest`).
- `retry_dlq.py` — the heart of failure handling. `route_failure`
  reads the `retry-count` header, strips a trailing `-retry` from
  the source topic name to find the base topic, and routes to the
  retry topic (count < 3) or the DLQ (count >= 3). `consume_with_retry`
  tolerates empty polls during rebalances (5 consecutive empty
  polls before giving up) and commits manually after each record.
- One group per domain: `eventsphere-orders`,
  `eventsphere-payments`, `eventsphere-inventory`,
  `eventsphere-notifications` (auto-commit fan-out demo), plus
  `eventsphere-dlq-inspectors` (read-only DLQ inspection) and
  `eventsphere-streams` (stream app).

### Stream processing (`stream-processing/`)

- `stream_app.py` — single consumer group; pure functions
  (`is_high_value_order`, `window_start`, `aggregate_payments`,
  `enrich_order`) are unit-tested without a broker. Payments are
  aggregated in 60-second event-time tumbling windows held in an
  in-memory dict and flushed to `payments-aggregated`. State is
  lost on restart — that is the documented trade-off versus the
  Java module.
- `java/` — Kafka Streams topology with `EXACTLY_ONCE_V2`,
  RocksDB state stores, and changelog topics for durability.

### Schemas (`schemas/`)

- Avro: `customer-event` v1 and v2. v2 adds `loyalty_points`
  (nullable, default `null`) and `preferred_language` (default
  `"en"`), so it is backward compatible: a v2 consumer reads v1
  data and fills defaults.
- JSON Schemas (Draft 7) mirror the same shapes for HTTP-style
  validation.
- `schema_registry_client.py` — REST client for Confluent Schema
  Registry, with a local fallback (fastavro for Avro, jsonschema
  for JSON Schema) when no registry is reachable. `evolution_demo.py`
  proves v1 data validates against the v2 schema.

### Connectors (`connectors/`)

- File source: `data/sample-events.jsonl` → topic `raw-file-events`.
- File sink: topic `orders` → `data/sink-output/`.
- Plain JSON configs for the Connect REST API; no database needed.

### Monitoring (`monitoring/`)

- `kafka-exporter` (JMX → Prometheus) + `metrics_exporter.py`
  (application counters: `eventsphere_produced_total`,
  `eventsphere_consumed_total`, `eventsphere_dlq_total` on :8000).
- Prometheus scrapes both; 5 alert rules (broker down, consumer
  lag, DLQ rate, error rate, under-replicated partitions).
- Grafana: two dashboards (broker overview, consumer lag), both
  parse-checked JSON.

## Data flow examples

**Happy path — an order:**

1. `event_producer` sends an order (key `order_id`, `acks=all`).
2. `order_consumer` (group `eventsphere-orders`) reads it, validates
   it, commits the offset manually.
3. The stream app copies orders over 1000 to `orders-enriched`
   with `high_value: true`.

**Failure path — a poison message:**

1. A malformed order (or one with `event_type=POISON` in tests)
   fails processing.
2. `route_failure` sends it to `orders-retry` with
   `retry-count: 1`, `error`, and `source-topic` headers.
3. The same consumer group reads the retry topic; after the 3rd
   failure it lands in `orders-dlq` with `retry-count: 3`.
4. `dlq_consumer` inspects DLQ records for diagnosis and replay.

## Failure modes considered

| Failure | Behaviour |
|---|---|
| Broker down | Producers retry with backoff; consumers poll until reconnect; no data loss (disk-backed log) |
| One broker of three down (Compose) | RF 3 + min ISR 2: partitions stay available; under-replicated alert fires |
| Consumer crash mid-batch | Manual commit: uncommitted offsets are reprocessed (at-least-once) |
| Poison message | Retry 3x, then DLQ; the main topic never blocks |
| Duplicate produce | Idempotent producer dedupes by producer-id + sequence |
| Schema change | Backward-compatible Avro evolution; old producers keep working |
| Stream app restart | In-memory windows lost (Python app); Java app recovers from changelog topics |

## తెలుగులో సారాంశం (Summary in Telugu)

ఈ ప్రాజెక్ట్‌లో producer మెసేజ్‌లు పంపుతుంది, Kafka వాటిని
భద్రంగా ఉంచుతుంది, consumer లు వాటిని చదివి పని చేస్తాయి.
ఏదైనా మెసేజ్ తప్పుగా ఉంటే, మూడు సార్లు మళ్ళీ ప్రయత్నించి,
తర్వాత DLQ అనే ప్రత్యేక topic లో పెడతారు. అందువల్ల ఒక్క
తప్పు మెసేజ్ వల్ల మొత్తం సిస్టమ్ ఆగిపోదు.
