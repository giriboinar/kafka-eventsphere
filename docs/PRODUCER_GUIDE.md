# Producer Guide

## The EventSphere producer

`producers/base_producer.py` wraps `kafka-python`'s `KafkaProducer`
with the configuration this project standardises on:

```python
KafkaProducer(
    bootstrap_servers=...,
    key_serializer=..., value_serializer=json.dumps + utf-8,
    acks="all",
    enable_idempotence=True,
    retries=5,
    max_in_flight_requests_per_connection=5,
    delivery_timeout_ms=120_000,
)
```

Why each setting matters is explained in `docs/KAFKA_BASICS.md`.
The wrapper adds:

- `send_sync(topic, key, value)` — send and wait for the ack,
  returning `RecordMetadata` (topic/partition/offset).
- `publish_with_retries(...)` — on top of the client's retries,
  application-level retries with exponential backoff + jitter for
  errors that escape the client (e.g. a full send buffer).

## Producer ante enti? (తెలుగులో)

Producer అంటే మెసేజ్‌లు పంపేవాడు. ఉదాహరణ: ఒక కస్టమర్ ఆర్డర్
చేసినప్పుడు, ఆ ఆర్డర్ వివరాలను producer Kafka topic లో పెడతాడు.
`acks=all` అంటే Kafka "సరే, రాసుకున్నాను" అని చెప్పిన తర్వాతే
producer ముందుకు వెళ్తాడు — అందుకే మెసేజ్ పోదు.

## Generating events

`producers/generators.py` builds realistic JSON events without any
external dependency (no Faker). Every generator takes a `seed` so
output is reproducible:

```python
from producers.generators import generate_order
event = generate_order(seed=42, index=0)
# {'event_id': '...', 'event_type': 'ORDER_PLACED', 'order_id': 'ORD-...',
#  'customer_id': 'CUST-...', 'total_amount': 2499.0, ...}
```

Event types:

| Generator | `event_type` values | Key field |
|---|---|---|
| `generate_customer` | `CUSTOMER_CREATED` | `customer_id` |
| `generate_payment` | `PAYMENT_SUCCEEDED`, `PAYMENT_FAILED` | `customer_id` |
| `generate_order` | `ORDER_PLACED`, `ORDER_CANCELLED` | `order_id` |
| `generate_inventory` | `INVENTORY_UPDATED` | `product_id` |

Timestamps are deterministic: base `2026-12-12T00:00:00Z` plus the
record index in seconds.

## CLI

```bash
# 50 mixed events across the 4 main topics
python -m producers.event_producer --count 50 --rate 10 --seed 42

# Only orders, into a specific topic
python -m producers.event_producer --event-type order --topic orders \
  --count 20 --rate 5 --seed 7
```

Real output from the verification run:

```
produced=50 failed=0
```

And the offsets it created (via `kafka-get-offsets.sh`):

```
customers:0:3   customers:1:3   customers:2:7
payments:0:2    payments:1:4    payments:2:7
orders:0:5      orders:1:5      orders:2:2
inventory:0:1   inventory:1:4   inventory:2:7
```

## Idempotence in practice

With `enable.idempotence=true`, each producer instance gets a
producer-id (PID) and each partition gets a sequence number. If a
send is retried after a timeout, the broker sees the same
(PID, partition, sequence) and drops the duplicate. The integration
test `test_producer_is_idempotent` asserts the live client config
normalises `acks="all"` to `-1` (kafka-python's representation of
"all") and `enable_idempotence` stays `True`.

## Transactions demo

```bash
python -m producers.transactions_demo
```

What it does:

1. Opens a transactional producer (`transactional.id=
   eventsphere-tx-demo`).
2. Sends 3 orders in a transaction and **commits**.
3. Sends 3 more orders in a transaction and **aborts**.

Real output from the verification run:

```
committed_keys=['ORD-86387', 'ORD-82226', 'ORD-16105']
aborted_keys=['ORD-23507', 'ORD-75066', 'ORD-20728']
```

A `read_committed` consumer sees only the first three. The aborted
three remain in the log (visible to `read_uncommitted` consumers and
to `kafka-console-consumer.sh`, which defaults to
`read_uncommitted`) but are never delivered to committed readers.

## Writing your own producer

```python
from producers.base_producer import EventSphereProducer
from producers.generators import generate_order

producer = EventSphereProducer(bootstrap_servers="localhost:9092")
try:
    meta = producer.send_sync("orders", key="ORD-1", value=generate_order(seed=1, index=0))
    print(meta.topic, meta.partition, meta.offset)
finally:
    producer.close()
```

Rules:

- Always set a **key** — it is what keeps ordering per entity.
- Never swallow send errors silently: `send_sync` raises, and
  `publish_with_retries` raises after its attempts are exhausted.
- Keep values JSON-serialisable; validate against the schemas in
  `schemas/` before sending in production code paths.

## Troubleshooting producers

| Symptom | Likely cause | Fix |
|---|---|---|
| `NoBrokersAvailable` | Broker not up / wrong port | `infrastructure/healthcheck.sh`; check port 9092 |
| Sends hang | Broker unreachable but TCP connects | Check broker logs; `KAFKA_OPTS` IPv4 flag (see TROUBLESHOOTING) |
| `NotLeaderOrFollowerException` on retry | Leader election in progress | Client retries; wait, then re-check |
| Duplicates in topic | Idempotence off or new producer instance per message | Reuse one producer; keep `enable_idempotence=true` |
