# Topic design notes — Kafka EventSphere

## Topics

| Topic | Partitions | Replication | Purpose |
|---|---|---|---|
| `customers` | 3 | 3 | Customer lifecycle events (signup, profile update) |
| `payments` | 3 | 3 | Payment attempts, authorisations, settlements |
| `orders` | 3 | 3 | Order placed / updated events (main pipeline input) |
| `inventory` | 3 | 3 | Stock movements (restock, reserve, ship) |
| `orders-enriched` | 3 | 3 | Stream output: orders over the high-value threshold |
| `payments-aggregated` | 3 | 3 | Stream output: per-customer 60s payment totals |
| `orders-retry` | 3 | 3 | Orders that failed processing and will be retried |
| `payments-retry` | 3 | 3 | Payments that failed processing and will be retried |
| `orders-dlq` | 3 | 3 | Orders that exhausted retries (poison messages) |
| `payments-dlq` | 3 | 3 | Payments that exhausted retries |
| `customers-dlq` | 3 | 3 | Customer events that exhausted retries |

`__consumer_offsets` is Kafka's internal topic. Never create, delete, or
produce to it by hand.

## Why 3 partitions?

- Partitions are the unit of parallelism: a consumer group can run at most
  one active consumer per partition for a topic. 3 partitions = up to 3
  consumers working in parallel per topic.
- The message **key** decides the partition (`hash(key) % partitions`), so
  all events for one `customer_id` / `order_id` land in the same partition
  and are consumed **in order** for that key.

## Why replication factor 3?

- Each partition has 1 leader + 2 followers (replicas). If a broker dies,
  a follower is elected leader and no committed data is lost (with
  `acks=all` + `min.insync.replicas=2`).
- On the single-broker laptop profile, use replication factor 1 — a
  replica cannot live on a broker that does not exist.

## Retention

All topics: `retention.ms=604800000` (7 days), `cleanup.policy=delete`.
DLQ topics keep poison messages for a week so failures can be inspected
and replayed. Nothing here uses log compaction; keys are not used as
"latest value" state.

## Creating / inspecting

```bash
./infrastructure/create-topics.sh            # idempotent, RF 3
REPLICATION_FACTOR=1 ./infrastructure/create-topics.sh   # single broker

kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
kafka-topics.sh --bootstrap-server localhost:9092 --list
```
