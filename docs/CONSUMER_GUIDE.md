# Consumer Guide

## The EventSphere consumers

`consumers/common.py` builds consumers with sane defaults:

```python
KafkaConsumer(
    bootstrap_servers=...,
    group_id=...,
    auto_offset_reset="earliest",
    enable_auto_commit=False,          # manual commit by default
    isolation_level="read_committed",
    value_deserializer=tolerant JSON,  # malformed payload -> {"_deserialization_error": ...}
    key_deserializer=utf-8 string,
)
```

A tolerant deserializer matters: one bad byte must not kill the
consumer loop. A record that fails JSON parsing arrives as a dict
with `_deserialization_error`, and the processing functions treat
that as a failure to be routed to retry/DLQ.

## Consumer ante enti? (తెలుగులో)

Consumer అంటే మెసేజ్‌లు చదివి పని చేసేవాడు. ఉదాహరణ: ఆర్డర్
మెసేజ్ వస్తే, consumer ఆ ఆర్డర్‌ని డేటాబేస్‌లో రాస్తాడు లేదా
ఈమెయిల్ పంపుతాడు. పని పూర్తయిన తర్వాతే "చదివాను" (commit) అని
Kafka కి చెప్తాడు. పని మధ్యలో ఆగిపోతే, అదే మెసేజ్ మళ్ళీ వస్తుంది —
అందుకే ఏ మెసేజ్ మిస్ అవ్వదు.

## Consumer groups in this project

| Group | Topics | Commit mode | Purpose |
|---|---|---|---|
| `eventsphere-orders` | `orders`, `orders-retry` | manual | Order processing |
| `eventsphere-payments` | `payments`, `payments-retry` | manual | Payment processing |
| `eventsphere-inventory` | `inventory`, `inventory-retry` | manual | Stock updates |
| `eventsphere-notifications` | `orders`, `payments`, `customers` | auto | Fan-out demo: same records, independent group, own offsets |
| `eventsphere-dlq-inspectors` | `*-dlq` | auto | Read-only DLQ inspection |
| `eventsphere-streams` | `orders`, `payments` | manual | Stream app (see `stream-processing/`) |

## Running them

```bash
python -m consumers.order_consumer --max-messages 25
python -m consumers.payment_consumer --max-messages 25
python -m consumers.inventory_consumer --max-messages 25
python -m consumers.notification_consumer --max-messages 25
python -m consumers.dlq_consumer --max-messages 10
```

Real output from the verification run:

```
orders: processed=12 failed=0 group=eventsphere-orders
payments: processed=13 failed=0 group=eventsphere-payments
```

## Retry and DLQ flow

Implemented in `consumers/retry_dlq.py`. On a processing failure:

1. `route_failure` reads the `retry-count` header (default 0).
2. It derives the **base topic** by stripping a trailing `-retry`
   from the topic the record was read from — so a failure on
   `orders-retry` still maps to base `orders`, never to a bogus
   `orders-retry-retry` topic.
3. If `retry-count < 3`: republish to `<base>-retry` with
   `retry-count + 1`, plus `error` and `source-topic` headers.
   `source-topic` is set only on the first failure, so the DLQ
   record still names the topic where the poison message first
   arrived.
4. If `retry-count >= 3`: publish to `<base>-dlq` with
   `retry-count: 3`.
5. The original offset is committed in both cases — the failure is
   now owned by the retry/DLQ topic, so the main topic never blocks.

Verified end to end by the integration test
`test_poison_message_lands_in_dlq_after_retries`: one poison order
is consumed 3 times (main → retry → retry) and lands in the DLQ
with headers `retry-count=3`, `source-topic=<main topic>`, and an
`error` mentioning "poison". Real log lines from the run:

```
routed failed record topic=... key=... retry=1 -> ...-retry
routed failed record topic=...-retry key=... retry=2 -> ...-retry
routed failed record topic=...-retry key=... retry=3 -> ...-dlq
```

## Empty polls and rebalances

When a consumer joins a group, the first polls are often empty
while the group rebalances. `consume_with_retry` and the stream app
tolerate 5 consecutive empty polls before stopping; `dlq_consumer`
does the same. Without this, short-lived consumers exit before
ever being assigned partitions.

## Rebalancing and ordering

- Partitions move between members during a rebalance. Code must
  assume a partition can be revoked at any time: commit often, keep
  per-record work idempotent.
- Ordering holds **per key** (same key → same partition → same
  order). Never assume global ordering across partitions.
- The notification consumer shows that multiple groups read the
  same topics independently — one group's lag never affects
  another's.

## Committing offsets

Manual commit (`commit_mode="manual"`) commits after each processed
record via `consumer.commit()`. If processing throws, the record is
routed to retry/DLQ and the offset is still committed — the failure
is recorded in the retry/DLQ topic, not by stalling the partition.
Auto commit (`commit_mode="auto"`) is used only by the notification
fan-out demo, where losing a notification on crash is acceptable.

## Troubleshooting consumers

| Symptom | Likely cause | Fix |
|---|---|---|
| Consumer exits immediately with 0 records | Rebalance not finished / empty-poll tolerance | It tolerates 5 empty polls; if still 0, check the group is subscribed and data exists (`kafka-get-offsets.sh`) |
| Lag grows forever | Processing slower than produce rate | Add members (same group, more partitions) or speed up processing |
| Same record processed repeatedly | Crash before commit, or exception after side effect | Make processing idempotent (keyed upserts, dedupe by `event_id`) |
| `CommitFailedError` | Rebalance revoked the partition mid-batch | Commit more often; handle the exception and continue |
| Records land in `-retry-retry` | Old bug, fixed | Upgrade `retry_dlq.py`; delete the stray topic (`kafka-topics.sh --delete`) |
