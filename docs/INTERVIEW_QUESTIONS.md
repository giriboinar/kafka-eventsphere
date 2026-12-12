# Kafka Interview Questions (40+)

For a DevOps / platform engineer with ~4 years of experience.
Answers are short, practical, and tied to this project where
possible.

## Interview ante enti? (తెలుగులో)

ఇంటర్వ్యూలో Kafka గురించి అడిగినప్పుడు, definition కంటే
"ఎందుకు, ఎప్పుడు, ఏమైతే ఏమవుతుంది" అని చెప్పాలి. ఉదాహరణ:
partition అంటే ఏమిటో కాదు, partition ఎందుకు కావాలో చెప్పాలి.
ఈ డాక్యుమెంట్‌లోని ప్రతి సమాధానం అలాగే రాశాను.

## Fundamentals

### 1. What is Kafka, in one minute?

A distributed event-streaming platform: producers append immutable
events to topics; consumers read them independently at their own
pace. It decouples services in time (producer and consumer need not
be up together) and in space (the producer does not know its
consumers). Used for event sourcing, messaging, log aggregation,
and stream processing.

### 2. Topic, partition, offset — define each.

- **Topic**: a named category/feed of events (`orders`).
- **Partition**: an ordered, append-only sequence of records inside
  a topic. A topic has 1..N partitions; ordering is guaranteed only
  within a partition.
- **Offset**: a monotonically increasing position of a record
  within its partition. Consumers track offsets per partition.

### 3. Why partition a topic?

Parallelism and scale. Each partition can live on a different
broker and be consumed by a different group member, so throughput
scales with partition count. The price: no global ordering, and
rebalances move partition ownership.

### 4. What decides which partition a record goes to?

The default partitioner hashes the **key** (same key → same
partition, preserving per-key order). With no key, records are
spread round-robin (sticky partitioning batches them per partition
for efficiency). A custom partitioner can override the rule.

### 5. What is KRaft, and why did Kafka drop ZooKeeper?

KRaft is Kafka's own Raft-based metadata quorum: controller nodes
store cluster metadata (topics, partitions, configs) in an
internal replicated log. It removes the ZooKeeper dependency —
one less system to operate, faster metadata propagation, and
support for many more partitions. Kafka 3.8 runs KRaft by default;
ZooKeeper mode was removed in Kafka 4.0.

### 6. Broker vs controller vs cluster?

- **Broker**: serves produce/fetch requests, stores partitions.
- **Controller**: (a broker elected to the controller role, or a
  dedicated controller node) manages metadata and leader election.
- **Cluster**: the set of brokers + controllers sharing one
  metadata quorum. This project runs one combined broker+controller
  locally and three in Compose.

### 7. Replication factor and ISR?

**RF** = copies of each partition. **ISR (in-sync replicas)** =
replicas that are caught up with the leader. `acks=all` waits for
all ISR members. `min.insync.replicas=2` with RF 3 means a write
needs 2 replicas up — one broker can die without blocking writes.

### 8. What is a consumer group, and what happens on rebalance?

A group of consumers cooperating on the same topics: each partition
is assigned to exactly one member. On member join/leave/crash, the
group **rebalances** — partitions are revoked and reassigned. During
a rebalance, consumption pauses briefly. Cooperative rebalancing
(`CooperativeStickyAssignor`) revokes incrementally to reduce the
pause.

### 9. At-most-once vs at-least-once vs exactly-once?

- **At-most-once**: commit offset before processing — fast, may
  lose records.
- **At-least-once**: commit after processing — may reprocess after
  a crash (duplicates), never loses.
- **Exactly-once**: idempotent producer + transactions + consumer
  reading only committed data. End-to-end exactly-once also needs
  the sink to be transactional or idempotent.

### 10. What is consumer lag, and why do you alert on it?

Lag = log-end-offset − committed-offset per partition. It measures
how far behind a group is. Alert on lag because a growing lag means
the consumer cannot keep up (slow processing, crash loop, or
under-provisioned partitions/members) — the business effect is
delayed orders, payments, or notifications.

## Producers

### 11. What does `acks=all` actually guarantee?

The leader waits until all in-sync replicas acknowledge the write
before replying success. It guarantees the record survives the
loss of any broker that is *not* in the ISR, and combined with
`min.insync.replicas` it bounds data-loss risk. It does not
guarantee the consumer has seen the record.

### 12. How does the idempotent producer work?

Each producer instance gets a producer-id (PID) from the broker.
Every batch carries (PID, partition, sequence number). If a retry
resends a batch, the broker recognises the sequence and drops the
duplicate. Requires `acks=all`, `retries > 0`, and
`max.in.flight.requests.per.connection ≤ 5`. In this project it is
on for every producer.

### 13. Producer sends are async — how do you know a send failed?

`send()` returns a Future; attach a callback or call `.get()`.
`send_sync` in this project blocks on the future and raises on
error. Never fire-and-forget in a path where loss matters.

### 14. What is `linger.ms` / batching, and the trade-off?

The producer batches records per partition for up to `linger.ms`
(or `batch.size` bytes) before sending, improving throughput and
compression. The trade-off is added latency (up to `linger.ms`) per
record. Low-latency paths use `linger.ms=0`; throughput paths raise
it.

### 15. When would you use a transactional producer?

When a set of writes must be atomic — all visible or none — e.g.
writing a payment event and its ledger entry together, or a
consume-transform-produce loop where the output and the input
offset commit must move together. Demo:
`producers/transactions_demo.py` (commit vs abort).

### 16. Key or no key?

Use a key when per-entity ordering or co-location matters
(`order_id`, `customer_id`). No key when order does not matter and
you want even spreading. Changing the keying strategy later
re-partitions history — decide early.

## Consumers

### 17. Manual vs auto offset commit?

**Manual**: the application commits after processing — control,
at-least-once. **Auto**: the client commits on a timer regardless
of processing — simpler, risks loss on crash and duplicates on
rebalance. This project uses manual for orders/payments/inventory
and auto only for the notification fan-out demo.

### 18. A consumer crashes after processing but before committing. What happens?

On restart it resumes from the last committed offset and
**reprocesses** the record. The fix is idempotent processing:
keyed upserts, or dedupe by `event_id` before applying the side
effect.

### 19. How do you handle a poison message?

Never let it block the partition. Catch the failure, route the
record to a retry topic with a retry-count header; after N
attempts (3 here), route to a DLQ with the error and original
topic in headers. Inspect and replay from the DLQ after fixing the
cause. Implemented in `consumers/retry_dlq.py`.

### 20. Why can a consumer read 0 messages right after starting?

Rebalance in progress (no partitions assigned yet), group offsets
already past the data, or `auto_offset_reset=latest` on a fresh
group. This project's consumers tolerate 5 empty polls before
giving up, specifically for the rebalance case.

### 21. `read_committed` vs `read_uncommitted`?

`read_committed` hides aborted transaction records; `read_uncommitted`
shows everything in the log, including aborted data. Use
`read_committed` for anything that acts on the data; the console
consumer defaults to `read_uncommitted`, which is why aborted demo
records are visible there but not to the project's consumers.

### 22. How do you scale a consumer group?

Add partitions first (a group cannot use more members than
partitions), then add members. Watch for skew: one hot key means
one hot partition, and no member count fixes that — fix the key.

### 23. What is a dead-letter queue, and what belongs in the headers?

A DLQ topic holds records that failed all retries. Headers should
carry: original topic (`source-topic`), retry count, the error
message, and ideally the first-failure timestamp. That is exactly
what this project writes, so on-call can diagnose without
guessing.

## Reliability and operations

### 24. A broker dies in a 3-broker cluster. Walk me through it.

The controller notices the missed heartbeat, elects new leaders
for the dead broker's partitions from the ISR, producers/consumers
get `NotLeaderOrFollowerException` briefly and retry against the
new leaders. With RF 3 / min ISR 2, writes continue. Alerts fire
for broker-down and under-replicated partitions; when the broker
returns, replicas re-sync and the alert clears.

### 25. How do you do a zero-downtime broker upgrade?

Rolling: take one broker out at a time (controlled shutdown moves
leadership first), upgrade, bring it back, verify ISR catches up,
repeat. Never restart all brokers at once — that loses quorum and
availability.

### 26. Disk full on a broker — what do you do?

Check retention first: lower `retention.ms` / `retention.bytes`
temporarily, or delete a topic's data. Then find the cause: a
stuck consumer group (offsets not advancing keeps segments? no —
retention is time/size based, so a stuck group does not retain
data; the cause is usually a retention misconfiguration or a
runaway producer). Add disk alerts well before 85%.

### 27. How do you monitor Kafka in production?

Three layers: **broker** (under-replicated partitions, active
controller, request latency, disk, JVM GC), **consumer** (lag per
group, commit rate, rebalance rate), **application** (produce
rate, DLQ rate, error rate). This project wires kafka-exporter +
a Python exporter into Prometheus with 5 alert rules and two
Grafana dashboards.

### 28. What does `kafka-consumer-groups.sh --describe` tell you?

Per group, per partition: current offset, log-end offset, lag,
consumer id, host, client id. "No active members" with lag 0 is
fine (group idle); lag > 0 with no members means nobody is
consuming at all.

### 29. Retention vs compaction — when each?

**Retention** (delete by time/size): event streams where history
beyond X is worthless. **Compaction** (keep latest per key):
changelog/state topics, config topics, CDC tables. Never compact a
topic whose consumers need the full history.

### 30. How do you safely delete a topic?

`kafka-topics.sh --delete` marks it for deletion; the controller
removes it. Confirm no producer/consumer references it, check
`auto.create.topics.enable` will not silently recreate it on the
next stray produce, and remember deletion is irreversible.

## Stream processing

### 31. Kafka Streams vs a plain consumer loop?

Kafka Streams adds: state stores (RocksDB) with changelog topics
for fault tolerance, windowed aggregations, joins, and
exactly-once processing — without writing rebalance/commit code
yourself. A plain loop (this project's Python app) is simpler and
fine for filters and stateless maps, but its in-memory windows are
lost on restart.

### 32. Tumbling vs hopping vs session windows?

- **Tumbling**: fixed, non-overlapping (60s buckets here).
- **Hopping**: fixed size, overlapping (e.g. 60s window every 10s).
- **Session**: gaps of inactivity define the window (user activity
  sessions). Choose by the question: "per minute" → tumbling;
  "rolling last minute" → hopping; "per visit" → session.

### 33. What is a state store, and what happens when the task moves?

A state store is local disk (RocksDB) holding aggregation state,
backed by a changelog topic. On rebalance, the new task restores
its store by replaying the changelog — fast warm-up, no data loss,
at the cost of restore time proportional to state size.

### 34. Event time vs processing time vs ingestion time?

- **Event time**: when the event happened (the timestamp in the
  payload).
- **Ingestion time**: when the broker appended it.
- **Processing time**: when the stream app read it.
Windowing on event time is correct but needs lateness handling
(grace period); processing time is simple but wrong under delays.
This project's windows use the event timestamp from the payload.

### 35. What does `EXACTLY_ONCE_V2` change?

It makes the whole read-process-write loop transactional: input
offsets, state updates, and output records commit atomically. A
crash mid-window replays from the last commit with no duplicates
downstream. Cost: slightly higher latency and the requirement that
downstream consumers use `read_committed`.

## Schemas and governance

### 36. Why a schema registry?

To enforce a contract between producers and consumers: every value
is validated against a registered schema version, and evolution
rules (backward/forward/full compatibility) are checked at
registration time, so a breaking change fails in CI instead of in
production at 2 a.m.

### 37. Backward vs forward vs full compatibility?

- **Backward**: new schema reads old data (add optional field with
  default). Old producers keep working.
- **Forward**: old schema reads new data (remove an optional field
  safely, or add a field the old reader ignores).
- **Full**: both directions. Rule of thumb: deploy consumers first
  for backward changes, producers first for forward changes.

### 38. Avro vs JSON Schema vs Protobuf — how do you choose?

- **Avro**: compact binary, schema evolution built in, best Kafka
  ecosystem support (this project).
- **Protobuf**: compact, strong codegen, great for polyglot gRPC
  shops.
- **JSON Schema**: human-readable, easy debugging, larger payloads.
  Choose Avro/Protobuf for high-throughput internal events, JSON
  Schema when humans must read the payloads.

### 39. A producer deploys a breaking schema change. What breaks first?

Consumers fail deserialization (or silently misread fields) and
their lag climbs; DLQ rate rises if the consumer routes failures
there. Prevention: registry compatibility checks in CI + a
canary consumer that validates before full rollout.

## Design scenarios

### 40. Design an order-notification system: order placed → email + SMS + push.

One `orders` topic, three consumer groups (email, sms, push), each
with its own offsets and retry/DLQ topics. Groups are independent:
an SMS outage never delays email. Each handler is idempotent on
`event_id` (a crash-replay must not send the email twice). The
notification consumer in this project is the skeleton of this.

### 41. How would you guarantee an event is processed exactly once end to end?

Three parts must all hold: idempotent producer (no duplicate
writes), transactional consume-process-produce or idempotent sink
(no duplicate effects), and offset commits inside the same
transaction as the output. Miss any one and you have at-least-once
with dedupe — which is what most teams actually run, with
`event_id` dedupe at the sink.

### 42. Your consumer lag spikes every day at 9 a.m. How do you investigate?

Check in order: (1) produce rate spike at 9 a.m.? (2) a slow
downstream (DB, API) at that hour? (3) GC pauses / rebalance storm
from deploys at 9 a.m.? (4) partition skew — one key dominating?
Fix the cause found: scale partitions/members, cache the slow
dependency, move the deploy window, or re-key.

### 43. When would you NOT use Kafka?

When you need request/response (use HTTP/gRPC), when ordering must
be global and total (Kafka orders per partition only), when the
volume is tiny and a queue (SQS/RabbitMQ) is simpler to operate,
or when consumers need selective per-message acknowledgement
(Kafka commits offsets, not individual messages).

### 44. How do you migrate a topic's data from one cluster to another?

MirrorMaker 2 (replication with offset translation), or a
consume-and-reproduce job for a cutover window. Keep both clusters
running, switch producers, let consumers drain the old cluster,
then switch consumers. Verify counts per partition before
decommissioning — `kafka-get-offsets.sh` on both sides.

## తెలుగులో చివరి మాట (Closing note in Telugu)

Kafka నేర్చుకోవడం అంటే definitions గుర్తుపెట్టుకోవడం కాదు.
Broker పడిపోతే ఏమవుతుంది, మెసేజ్ తప్పుగా ఉంటే ఏమవుతుంది,
consumer వెనుకబడితే ఏం చేయాలి — ఈ మూడు ప్రశ్నలకు సమాధానం
తెలిస్తే, ఇంటర్వ్యూలో చాలా వరకు కవర్ అవుతుంది.
