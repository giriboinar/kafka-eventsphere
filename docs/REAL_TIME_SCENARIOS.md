# Real-Time Scenarios

How the pieces of this project map to production situations a
DevOps / platform engineer actually meets. Each scenario names the
EventSphere parts involved and what to watch.

## Scenarios ante enti? (తెలుగులో)

ఈ ప్రాజెక్ట్‌లోని ప్రతి భాగం నిజమైన పనిలో ఎక్కడ ఉపయోగపడుతుందో
ఈ డాక్యుమెంట్ చెబుతుంది. ఉదాహరణ: ఆర్డర్ వచ్చినప్పుడు ఏమవుతుంది,
పేమెంట్ ఫెయిల్ అయితే ఏమవుతుంది, ఒక server పడిపోతే ఏమవుతుంది.

## 1. E-commerce order pipeline

**Flow.** Checkout service → `orders` topic → order service
(validates, reserves stock) → `orders-enriched` for orders over
₹1000 → fulfilment.

- Producer: `producers/event_producer.py` with `--event-type order`.
- Consumer: `eventsphere-orders` group, manual commit — an order is
  committed only after the reservation succeeds, so a crash
  replays it instead of losing it.
- Stream app: high-value filter to `orders-enriched`.
- Key: `order_id` — all events for one order stay in order.

**Watch:** consumer lag on `eventsphere-orders`; DLQ rate on
`orders-dlq` (a spike means the order service is rejecting a
shape of order it never saw before).

## 2. Payment processing with retries

**Flow.** Payment gateway callback → `payments` → payment consumer
calls the ledger → on transient failure, retry 3x → DLQ for
manual reconciliation.

- Key: `customer_id` — a customer's payments are processed in
  order, so a refund never overtakes the original charge.
- Stream app: 60-second tumbling windows per customer into
  `payments-aggregated` — the input to a fraud/velocity check
  ("more than 5 payments in 60 seconds").
- Transactions demo: the ledger write and the `payments` produce
  happen in one transaction in a real system, so a payment is never
  recorded without its event (and vice versa).

**Watch:** `payments-aggregated` output; the `error` header on DLQ
records tells reconciliation exactly why each payment failed.

## 3. Inventory updates from many warehouses

**Flow.** Each warehouse publishes `INVENTORY_UPDATED` with key
`product_id`. The inventory consumer keeps a per-product count.

- Same key → same partition → the count never goes backwards
  because of reordering.
- Compaction (not enabled here, but the natural next step) would
  keep only the latest count per product in a state topic.

**Watch:** partition skew — if one `product_id` dominates, one
partition does all the work. Fix by splitting the key (e.g.
`warehouse:product`) when ordering per product is not required.

## 4. One broker dies (3-broker Compose stack)

**Flow.** Stop `kafka-2` (`docker compose stop kafka-2`).

- RF 3, min ISR 2: partitions with a replica on the dead broker
  keep serving from the remaining replicas.
- The controller elects new leaders; producers/consumers see a
  brief `NotLeaderOrFollowerException` and retry.
- Alerts: `KafkaBrokerDown` and `KafkaUnderReplicatedPartitions`
  fire in Prometheus.

**Script:** `scripts/broker-failure-demo.sh` documents the exact
commands and what to observe. It is Compose-only and was not run
in the build sandbox (no Docker).

## 5. Poison message in production traffic

**Flow.** A producer ships a schema-breaking event (wrong type for
`total_amount`, missing `order_id`).

- The tolerant deserializer in `consumers/common.py` turns a
  malformed payload into a `_deserialization_error` dict instead
  of crashing the loop.
- `process_order_record` raises; `route_failure` moves the record
  to `orders-retry` (3 attempts, visible in the retry topic), then
  to `orders-dlq` with headers: `retry-count: 3`,
  `source-topic: orders`, `error: <reason>`.
- The main topic never stalls; other orders keep flowing.
- On-call reads the DLQ with `dlq_consumer`, fixes the producer,
  and replays the DLQ records by republishing them to `orders`.

**Verified:** the integration test does exactly this with a
dedicated topic set, and the manual drain of old poison records
during verification routed 7 records to `orders-dlq`.

## 6. Schema evolution without downtime

**Flow.** The customer service needs `loyalty_points` on customer
events.

1. Register `customer-event` v2 (adds optional `loyalty_points`
   with default `null` + `preferred_language` default `"en"`).
2. Deploy v2 **consumers** first — they read v1 data fine
   (defaults fill in).
3. Deploy v2 **producers**.
4. Old v1 consumers still running? They ignore unknown fields
   (Avro reader with an older schema skips them).

`schemas/evolution_demo.py` proves steps 2–3 locally: a v1 record
validates against the v2 schema. Verified output:

```
v1 record validates against v1 schema: True
v2 record validates against v2 schema: True
v1 record validates against v2 schema (backward compat): True
```

**Rule that must never be broken:** never remove a field, never
change a field's type, never remove a default — or the evolution
is no longer backward compatible.

## 7. Backfill / replay

A new service needs the last 7 days of orders. It joins with a
fresh consumer group and `auto_offset_reset=earliest`, and replays
from the start of retention. No producer changes, no downtime for
existing consumers — each group tracks its own offsets. This is
why events are immutable facts, not commands.

## 8. Monitoring a release

**Flow.** A new consumer version deploys.

- Grafana `consumer-lag.json`: lag for the group should stay flat;
  a rising slope means the new version is slower (or crashing and
  rebalancing).
- `eventsphere_dlq_total` (metrics exporter): a step up right
  after deploy means the new version rejects a record shape the
  old one accepted — roll back, check the DLQ `error` headers.
- `KafkaBrokerDown` / `KafkaUnderReplicatedPartitions`: broker
  health is independent of the release; if they fire, it is not
  the consumer's fault.

## 9. Local development without Docker

The whole project runs on one laptop: JDK + Kafka tarball + venv
(see `docs/PROJECT_SETUP.md`). The single-node KRaft broker,
`verify-setup.sh`, and `demo.sh` are the inner loop. Compose is
for the multi-broker, registry, and Connect pieces that need
containers.
