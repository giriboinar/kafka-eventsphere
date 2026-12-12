# Kafka Basics

## What is Kafka?

Apache Kafka is a distributed **event streaming platform**. Three
ideas cover most of it:

1. **Events are immutable facts.** An event is a key + value + timestamp,
   e.g. "order ORD-123 was placed for ₹2,500". Once written to Kafka,
   an event is never changed — consumers read it as many times as
   they need.
2. **Topics are append-only logs.** A topic is a named log, split into
   **partitions**. Producers append; consumers read from an offset
   (a position) in a partition. The log stays on disk for a
   configured retention period, so a new consumer can replay history.
3. **Producers and consumers are decoupled.** The producer does not
   know who consumes. Multiple consumer groups can read the same
   topic independently, each tracking its own offsets.

## Kafka ante enti? (తెలుగులో)

Kafka అంటే ఒక పెద్ద నోట్‌బుక్ లాంటిది. Producer నోట్‌బుక్‌లో
విషయాలు రాస్తుంది. Consumer ఆ నోట్‌బుక్‌ని చదువుతుంది. రాసినది
చెరిగిపోదు, ఎవరైనా ఎప్పుడైనా మళ్ళీ చదవవచ్చు. ఒకే నోట్‌బుక్‌ని
చాలా మంది వేర్వేరుగా చదవవచ్చు — ప్రతి ఒక్కరూ తాము ఎక్కడి వరకు
చదివారో గుర్తుపెట్టుకుంటారు. అదే offset.

## Core concepts

### Broker and cluster

A **broker** is one Kafka server. A **cluster** is a set of brokers
that share metadata. Since Kafka 2.8 / 3.x, clusters run in **KRaft
mode**: a quorum of controllers stores metadata in an internal log,
so ZooKeeper is no longer needed. This project uses KRaft only.

### Topic, partition, offset

```
topic "orders"  (3 partitions, RF 1)
  partition 0:  [0][1][2][3] ...   <- offsets
  partition 1:  [0][1][2] ...
  partition 2:  [0][1][2][3][4] ...
```

- **Partition** = an ordered, immutable sequence of records.
  Ordering is guaranteed *within* a partition, never across
  partitions.
- **Offset** = the position of a record inside its partition.
- **Replication factor (RF)** = how many brokers hold a copy of each
  partition. RF 3 survives two broker losses; RF 1 survives none.
  The local single broker in this project uses RF 1; the Compose
  stack uses RF 3.

### Producer

Sends records to a topic. The **key** decides the partition
(default partitioner hashes the key), so all records with the same
key land in the same partition — in order. In this project, orders
are keyed by `order_id` and payments by `customer_id`.

Key producer settings used here:

| Setting | Value | Why |
|---|---|---|
| `acks` | `all` | Wait for all in-sync replicas: no lost writes |
| `enable.idempotence` | `true` | Broker dedupes retries by producer-id + sequence |
| `retries` | `5` | Retry transient errors |
| `max.in.flight.requests.per.connection` | `5` | Safe with idempotence enabled |
| `delivery.timeout.ms` | `120000` | Upper bound for a send attempt |

### Consumer and consumer groups

A **consumer group** is a set of consumers that cooperate: each
partition is assigned to exactly one member at a time, so work is
split and load-balanced. If a member dies, its partitions are
reassigned (**rebalance**).

- **Offset commit** = the group recording "we processed up to
  offset N". On restart, consumption resumes from the committed
  offset.
- **Manual commit** (used for orders/payments here): commit only
  after successful processing → at-least-once delivery.
- **Auto commit**: commit on a timer whether or not processing
  succeeded → risk of losing records on crash.

### Consumer lag

`lag = log-end-offset - committed-offset`. Lag > 0 means the group
is behind. `kafka-consumer-groups.sh --describe` shows it per
partition. Real output from this project:

```
GROUP              TOPIC    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
eventsphere-orders orders   0          31              31              0
eventsphere-orders orders   1          26              26              0
eventsphere-orders orders   2          16              16              0
```

Lag 0 on every partition = fully caught up.

### Delivery semantics

- **At-most-once**: commit before processing. Fast, can lose data.
- **At-least-once**: commit after processing. Can reprocess on
  crash (duplicates possible) — the default for this project.
- **Exactly-once**: transactions + idempotent producer + consumer
  reading committed data only. The Java Streams module uses
  `EXACTLY_ONCE_V2`; the Python transactions demo shows the
  producer side.

### Exactly-once, in one paragraph

The producer gets a `transactional.id`. It calls
`init_transactions`, `begin_transaction`, sends records, then
`commit_transaction` (or `abort_transaction`). The broker writes a
transaction marker; consumers with `isolation.level=read_committed`
only see committed records. Aborted records stay in the log but are
never delivered to such consumers.

### Retention and compaction

- **Retention** (default here: 1 hour on the local broker, set in
  the KRaft properties): old segments are deleted after the
  retention period, even if nobody consumed them.
- **Log compaction**: keeps only the latest value per key. Useful
  for changelog / state topics, not used for the event topics here.

## Commands you will use daily

```bash
# List topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe a topic
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

# Tail a topic (from the beginning)
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --from-beginning --max-messages 5

# Group status
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group eventsphere-orders

# Offsets per partition
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
```

In this sandbox, Java tools need
`KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"` — see
`docs/TROUBLESHOOTING.md` for why.
