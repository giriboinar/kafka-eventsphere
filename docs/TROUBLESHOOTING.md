# Troubleshooting

Real problems hit while building and verifying this project on
12 Dec 2026, with the actual fixes. Nothing here is theoretical.

## Troubleshooting ante enti? (తెలుగులో)

ఏదైనా పని చేయకపోతే, ముందు broker నడుస్తుందో లేదో చూడండి.
తర్వాత topic ఉందో లేదో చూడండి. చివరగా logs చూడండి. చాలా
సమస్యలు ఈ మూడు చెక్‌లతోనే తేలుతాయి.

## 1. Broker dies seconds after start: `OutOfMemoryError: Java heap space`

**Symptom.** A single-node KRaft broker starts, logs "Kafka Server
started", then dies ~2.5–3 seconds later. The log shows:

```
java.lang.OutOfMemoryError: Java heap space
    at java.base/java.nio.ByteBuffer.allocate(ByteBuffer.java:363)
    at org.apache.kafka.common.network.NetworkReceive.readFrom(NetworkReceive.java:102)
```

Raising the heap (256M → 512M → 768M → 1G) does **not** help.
Changing ports (9092/9093 → 19092/19093) does **not** help.

**Root cause (found with `strace`).** The JVM's internal client
connected via an IPv6-mapped address (`::ffff:127.0.0.1`), and the
sandbox routes IPv6-mapped loopback connections to a gateway
service. The first 4 bytes the client read were the ASCII string
`"muse"` (`0x6D757365`), which Kafka interprets as a frame length
of ~1.8 GB — so `ByteBuffer.allocate` asks for 1.8 GB and the JVM
dies. The broker was fine; its own client was reading garbage from
a hijacked loopback connection.

**Fix.** Force IPv4 for every JVM process:

```bash
export KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"
```

With that flag the broker started cleanly and stayed up. Every
Kafka Java tool in this environment needs the same flag; the
project scripts set it as a default when it is not already set
(`infrastructure/create-topics.sh`, `infrastructure/healthcheck.sh`,
`scripts/*.sh`). Python clients (kafka-python) are unaffected —
they connect over IPv4 by default.

**Lesson.** If the heap OOMs at *any* heap size, the "length" being
allocated is corrupt data, not a real message. Check what the
socket actually returned before tuning memory.

## 2. `kafka-topics.sh` fails with `OutOfMemoryError` / AdminClient exits

Same root cause as #1: the tool JVM without the IPv4 flag. Export
`KAFKA_OPTS` before running any `kafka-*.sh` tool, or run the
project wrappers, which set it for you.

## 3. `NoBrokersAvailable` from Python clients

- Broker is not running: `ps aux | grep kafka`, or
  `./infrastructure/healthcheck.sh`.
- Wrong bootstrap address: default is `localhost:9092`; check
  `BOOTSTRAP_SERVERS`.
- Broker is still starting: KRaft format + start takes a few
  seconds; `verify-setup.sh` waits for the port.

## 4. Consumer reads 0 messages though the topic has data

- **Group already committed past the data.** A group that consumed
  earlier resumes from its committed offset. Use a fresh group id,
  or `--from-beginning` with `kafka-console-consumer.sh`.
- **Rebalance not finished.** Short-lived consumers can exit
  during the join. The project consumers tolerate 5 empty polls.
- **Wrong topic name.** `kafka-topics.sh --list` to confirm.

## 5. `NotLeaderOrFollowerException` / `LEADER_NOT_AVAILABLE`

The partition leader is electing (broker restart, first topic
creation). The clients retry automatically; if it persists, check
the broker is actually up and the controller quorum is healthy
(`kafka-metadata-quorum.sh` on Compose, or the broker log).

## 6. RF 3 topic creation fails on a single broker

```
org.apache.kafka.common.errors.InvalidReplicationFactorException:
Replication factor: 3 larger than available brokers: 1
```

A single broker cannot host 3 replicas. Use
`REPLICATION_FACTOR=1` locally; RF 3 belongs to the 3-broker
Compose stack. `create-topics.sh` takes `PARTITIONS` and
`REPLICATION_FACTOR` from the environment.

## 7. `orders-retry-retry` topic appears

A bug in an early version of `retry_dlq.py`: routing a failure
read from `orders-retry` appended `-retry` again. Fixed by
stripping a trailing `-retry` before the topic-map lookup.
Delete the stray topic:

```bash
export KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"
kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic orders-retry-retry
```

## 8. Maven cannot reach Maven Central (`ClientProtocolException`)

In the build sandbox, Maven's HTTP client fails through the egress
proxy (`The server failed to respond with a valid HTTP response`)
even with proxy credentials configured — while `curl` through the
same proxy returns 200. The Java code was verified by compiling
with `javac` against the Kafka 3.8.0 jars instead. On a normal
machine with direct internet, `mvn package` works as documented.

## 9. Docker Compose files fail `docker compose config`

- Every `${VAR}` must have a default in `.env.example` or an
  inline `:-default`. `scripts/validate_files.py` checks the YAML
  parses; compose itself validates references at runtime.
- The KRaft `CLUSTER_ID` must be identical across all three
  brokers — it comes from one env var, never three different ones.

## 10. Schema Registry client falls back to local validation

`SchemaRegistryClient` logs `registry: unavailable ...` and uses
fastavro/jsonschema locally. That is the designed fallback when no
registry runs on `localhost:8081`. Start the Compose stack (which
includes Schema Registry) to exercise the REST path.

## 11. `dlq_consumer.py` crashed with `NameError: name 'time' is not defined`

A missing `import time` in an early version of the file. Fixed;
the full test suite caught the regression path. General rule: run
`make check` (byte-compile) after every edit — it catches exactly
this class of error without a broker.

## 12. Ports already in use

```bash
ss -ltnp | grep -E '9092|9093|8081|9021|3000'
```

Kill the stale process, or point `BOOTSTRAP_SERVERS` at the
running broker. Never run two KRaft nodes on the same log dir.

## Quick diagnostic sequence

```bash
./scripts/verify-setup.sh          # deps + broker + topics
./infrastructure/healthcheck.sh     # broker + topic list
kafka-topics.sh --bootstrap-server localhost:9092 --list
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
tail -50 /tmp/kraft-combined-logs/server.log   # local broker log
```
