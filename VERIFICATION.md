# VERIFICATION.md — Evidence Log

Dated: **12 Dec 2026** (Asia/Kolkata, UTC+5:30).
Build machine: root on Ubuntu 24.04.5 LTS, Python 3.12.3, pip 24.0.
Rule followed throughout: nothing is claimed to work unless it was
run and its output was seen. Anything not run is listed under
**Not verified** at the end.

## 1. Environment

| Check | Command | Result |
|---|---|---|
| OS | `lsb_release -a` | Ubuntu 24.04.5 LTS |
| Python | `python3 --version` | 3.12.3 |
| Java | `apt-get install -y openjdk-17-jdk` then `java -version` | `openjdk version 17.0.21.1` |
| Maven | `apt-get install -y maven` then `mvn -version` | Apache Maven 3.8.7, Java 17.0.21.1 |
| Network | `curl -sI https://archive.apache.org/dist/kafka/3.8.0/` | HTTP 200 |
| Kafka | download `kafka_2.13-3.8.0.tgz` (120,735,482 bytes) → extract to `/opt/kafka` | `kafka-topics.sh --version` → `3.8.0` |
| Docker | `docker --version` | **Not available** — see §9 |

Python venv at `/home/hatch/workspace/kafka-eventsphere/.venv`
(pinned `requirements.txt`):

```
kafka-python==3.0.13  pytest==9.2.0  jsonschema==4.26.0
requests==2.34.2  fastavro==1.14.0  prometheus_client==0.26.0
PyYAML==6.0.4
```

The venv is git-ignored and was **deleted before handoff** (see §11);
recreate with `make install`.

## 2. Broker startup — the IPv6-loopback saga (real root cause)

A single-node KRaft broker was started from the stock
`kraft/server.properties` with two changes (`num.network.threads=2`,
`num.io.threads=2`, `log.retention.hours=1`), saved as
`/tmp/server-small.properties`, log dir `/tmp/kraft-combined-logs`,
cluster id `iX-ZycksSHu-UJrURzZKzg` (in `/tmp/kafka_cluster_id.txt`).

**Failure.** The broker died ~2.5–3 s after every start:

```
java.lang.OutOfMemoryError: Java heap space
    at java.base/java.nio.ByteBuffer.allocate(ByteBuffer.java:363)
    at org.apache.kafka.common.network.NetworkReceive.readFrom(NetworkReceive.java:102)
    at org.apache.kafka.common.network.KafkaChannel.receive(KafkaChannel.java:462)
```

Heap sizes 256M/512M/768M/1G all failed. Ports 9092/9093 and
19092/19093 both failed. An abandoned second config
(`/tmp/server-alt.properties`, cluster id
`5bJjzlLCQoO9pEcjHdiNJw`, `/tmp/kraft-alt-logs`) failed identically.

**Diagnosis.** `strace` on the broker showed the JVM's internal
client connecting via IPv6-mapped `::ffff:127.0.0.1:19093`, and the
first 4 bytes read were ASCII `"muse"` (`0x6D757365` ≈ 1.8 GB) —
the sandbox routes IPv6-mapped loopback to a gateway service that
answers with that string. Kafka read those bytes as a frame length
and tried to allocate 1.8 GB. The broker was healthy; its client
was reading garbage.

**Fix.** Force IPv4 for every JVM process:

```bash
export KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"
export KAFKA_HEAP_OPTS="-Xmx256M"
```

The broker then started cleanly at **06:05:10 IST, PID 12854**,
logging `Kafka Server started`, listening on `0.0.0.0:9092`
(PLAINTEXT) and `0.0.0.0:9093` (CONTROLLER). Proof:

```bash
$ kafka-topics.sh --bootstrap-server localhost:9092 --list
__consumer_offsets
__transaction_state
customers
...
```

**Consequence for this repo.** Every Kafka shell-tool invocation in
this environment needs the IPv4 flag. The project scripts
(`infrastructure/create-topics.sh`, `infrastructure/healthcheck.sh`,
`scripts/*.sh`) export it as a default when unset. Python clients
(kafka-python) connect over IPv4 by default and are unaffected.
This is documented in `docs/TROUBLESHOOTING.md` (§1–2) because the
same symptom reappeared the moment a script ran `kafka-topics.sh`
without the flag (`UNHEALTHY: topic list failed` + the identical
`OutOfMemoryError` in the AdminClient thread).

## 3. Topics (real broker)

Created with `infrastructure/create-topics.sh`
(`PARTITIONS=3 REPLICATION_FACTOR=1` — RF 3 is impossible on one
broker; RF 3 belongs to the 3-broker Compose stack):

```
customers  customers-dlq  inventory  inventory-dlq  inventory-retry
orders  orders-dlq  orders-enriched  orders-retry
payments  payments-aggregated  payments-dlq  payments-retry
```

13 project topics. Describe output (12 Dec 2026):

```
Topic: orders  TopicId: rzUuoXFERK6vFmR56CFmEA  PartitionCount: 3  ReplicationFactor: 1
    Configs: cleanup.policy=delete,segment.bytes=1073741824,retention.ms=604800000
    Topic: orders  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
    Topic: orders  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
    Topic: orders  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

## 4. Producer → broker (real)

```bash
$ python -m producers.event_producer --count 50 --rate 10 --seed 42
produced=50 failed=0
```

Offsets after the run (`kafka-get-offsets.sh`):

```
customers:0:3  customers:1:3  customers:2:7      (total 13)
payments:0:2   payments:1:4   payments:2:7       (total 13)
orders:0:5     orders:1:5     orders:2:2         (total 12)
inventory:0:1  inventory:1:4  inventory:2:7      (total 12)
```

## 5. Consumers → committed offsets (real)

```bash
$ python -m consumers.order_consumer --max-messages 25
orders: processed=12 failed=0 group=eventsphere-orders
$ python -m consumers.payment_consumer --max-messages 25
payments: processed=13 failed=0 group=eventsphere-payments
```

`kafka-consumer-groups.sh --describe` (group `eventsphere-orders`,
topic `orders`): `CURRENT-OFFSET = LOG-END-OFFSET` on all three
partitions (31/31, 26/26, 16/16), **LAG 0**. ("No active members"
in the output is expected — the consumers had exited.)

## 6. Transactions demo (real)

```bash
$ python -m producers.transactions_demo
committed_keys=['ORD-86387', 'ORD-82226', 'ORD-16105']
aborted_keys=['ORD-23507', 'ORD-75066', 'ORD-20728']
```

3 committed orders visible to `read_committed` consumers; 3
aborted orders never delivered to them.

## 7. Stream app (real)

```bash
$ python stream-processing/stream_app.py --max-messages 30
seen=28 enriched=14
```

- `orders-enriched` offsets: 7/5/2. Sample enriched record carries
  `high_value: true` (filter `total_amount > 1000`).
- `payments-aggregated` offsets: 2/4/7. Sample aggregate carries
  `window_start`, `window_end`, `total_amount`, `payment_count`
  (60 s tumbling event-time windows).

## 8. Retry / DLQ (real)

Poison records from the early test runs were drained through the
real consumer; the routing log shows the exact 3-attempt path:

```
routed failed record topic=orders-retry key=...-ORD-POISON-1 retry=3 -> orders-dlq
    error=explicit poison marker (event_type=POISON)
orders: processed=0 failed=7 group=eventsphere-orders
```

Final `orders-dlq` offsets: `orders-dlq:0:0  orders-dlq:1:2
orders-dlq:2:3` (5 poison records). The integration test
`test_poison_message_lands_in_dlq_after_retries` proves the full
path on dedicated topics: main → retry → retry → DLQ, with headers
`retry-count=3`, `source-topic=<original topic>`,
`error` mentioning "poison".

A stray topic `orders-retry-retry` (auto-created by the pre-fix
routing bug) was deleted with `kafka-topics.sh --delete`; a later
`--list | grep -c retry-retry` returned `0`.

## 9. Tests (real)

```bash
$ BOOTSTRAP_SERVERS=localhost:9092 .venv/bin/pytest -q
46 passed, 238 warnings in 25.89s
```

42 unit tests (mocked `KafkaProducer`/`KafkaConsumer`: producer
retry logic, generator schema conformance, retry/DLQ routing,
stream filter/aggregate logic) + 4 integration tests against the
real broker (produce→consume→commit, DLQ flow, idempotent config,
transactions commit-visible/abort-hidden).

**Failure history (fixed, not hidden).** The first integration run
was 2 passed / 2 failed:
1. DLQ routing produced `orders-retry-retry` — fixed by stripping
   a trailing `-retry` from the source topic before the topic-map
   lookup; a regression unit test locks the behaviour.
2. kafka-python normalises `acks="all"` to `-1` in live client
   config — the assertion was corrected (the constructor-arg unit
   test still asserts `"all"`).
3. A follow-up run failed one assertion: the DLQ `source-topic`
   header named the retry topic instead of the original topic —
   fixed by setting `source-topic` only on the first failure.
4. `fastavro.validate()` raises instead of returning `False` —
   fixed with `raise_errors=False`.
5. `consumers/common.py` name shadowing (`make_consumer` parameter
   shadowed the `resolve_bootstrap_servers` helper) — helper
   renamed; all 5 consumer CLIs updated.
6. Consumers exited on the first empty poll during rebalance —
   5-empty-poll tolerance added to `consume_with_retry`,
   `dlq_consumer.py`, `stream_app.py`.
7. `dlq_consumer.py` crashed with `NameError: name 'time' is not
   defined` (missing import) — found by running the CLI, fixed,
   full suite re-run green.

`make check` (byte-compile + file validation):

```
COMPILE_OK
validate_files: OK (6 yaml, 7 json, 4 avro checked)
```

## 10. Schemas, metrics, setup checks (real)

**Evolution demo:**

```
v1 record validates against v1 schema: True
v2 record validates against v2 schema: True
v1 record validates against v2 schema (backward compat): True
registry: unavailable (no Schema Registry at http://localhost:8081: ...)
  — local validation above is the result.
```

**Metrics exporter** (port 8001, killed after the check):

```
# HELP python_gc_objects_collected_total Objects collected during gc
eventsphere_produced_total{topic="customers"} 0.0
eventsphere_produced_total{topic="payments"} 0.0
eventsphere_produced_total{topic="orders"} 0.0
...
metrics exporter listening on :8001 (GET /metrics)
```

The `eventsphere_*` series are initialised at 0 so `/metrics`
exposes them before the first event. (The first run showed only
Python runtime metrics because no labelled series had been created
yet — fixed by initialising the series at startup.)

**Setup check:**

```
$ ./scripts/verify-setup.sh
OK   python3 present
OK   venv exists
OK   kafka-python importable
OK   broker reachable
OK   topic customers
OK   topic payments
OK   topic orders
OK   topic inventory
OK   topic orders-enriched
OK   topic payments-aggregated
VERIFY_EXIT:0
```

(An earlier run failed `broker reachable` — the healthcheck script
ran `kafka-topics.sh` without the IPv4 flag; fixed by defaulting
`KAFKA_OPTS` inside the script.)

**Demo script:** `./scripts/demo.sh` ran end-to-end and printed
`demo complete.` with consumer-group tables showing LAG 0 on the
main topics.

## 11. Java Kafka Streams module

- `mvn compile` (Maven 3.8.7, JDK 17): **FAILED in this
  environment.** The sandbox egress proxy answers Maven's HTTP
  client with an invalid HTTP response
  (`ClientProtocolException: The server failed to respond with a
  valid HTTP response`), even with proxy credentials configured —
  while `curl` through the same proxy returns HTTP 200 for Maven
  Central. A no-auth proxy test also returned 200, so the failure
  is Maven's transport through this proxy, not authentication.
  The temporary proxy settings file used for the attempt was
  deleted immediately after; no credential was written to the
  repository or left on disk.
- `javac` compile against the exact Kafka 3.8.0 jars from the
  broker distribution: **SUCCEEDED.**

```bash
javac -cp "/opt/kafka/libs/kafka-streams-3.8.0.jar:...:slf4j-api-1.7.36.jar" \
  -d /tmp/java-classes OrderEnrichmentStream.java
# JAVAC_OK — OrderEnrichmentStream.class produced
```

So the Java source is verified to compile; the Maven build itself
was not run to completion here. On a machine with direct Maven
Central access, `mvn package` is the expected path. This is also
stated in `stream-processing/java/README.md`.

## 12. Docker Compose — YAML validation only

Docker was **not available** in the build environment, so no
container was ever started. What was verified:

- `docker-compose.yml` and `docker-compose.single.yml` parse as
  valid YAML (covered by `scripts/validate_files.py`).
- Every `${VAR}` referenced in the Compose files has either an
  inline `:-default` or an entry in `.env.example` (checked by
  grepping all references against `.env.example`; two Grafana
  variables found missing were added to `.env.example`).
- All Grafana dashboard JSON files parse (`validate_files.py`).

## 13. File inventory

Final tree (after cleanup — see §14) is recorded in the appendix
below at handoff time. Counts: **76 files**, 13 topics, 42 unit +
4 integration tests, 44 interview Q&As, 9 docs (README +
ARCHITECTURE at root, 7 guides in `docs/`), 5 alert rules,
2 Grafana dashboards.

## 14. Cleanup and broker shutdown

Before handoff:
1. Deleted `.venv/`, all `__pycache__/` dirs, `.pyc` files, and
   `.pytest_cache/` from the project directory.
2. Confirmed no secrets anywhere: `.env.example` holds placeholders
   only; `grep` for password/token/key material in the tree returns
   nothing but the placeholder names themselves.
3. Stopped the broker cleanly with `kill <pid>` (PID 12854,
   recorded in `/tmp/kafka-broker.pid`), waited for exit, and
   confirmed no `java` Kafka processes remained
   (`ps aux | grep -i kafka` empty). Broker data lives in
   `/tmp/kraft-combined-logs` (outside the repo) and was left for
   the operator to remove.

## 15. NOT verified (honest list)

- **Docker Compose stack never container-run** (no Docker):
  3-broker KRaft cluster, Schema Registry live, Kafka Connect live,
  kafbat-ui, kafka-exporter, Prometheus scraping, Grafana
  dashboards rendered visually — all YAML/JSON-validated only.
- **Schema Registry REST path never exercised** (no registry
  running): only the local fastavro/jsonschema fallback was run.
- **Kafka Connect source/sink never executed** (needs Connect).
- **Java Streams topology never executed** (needs a built jar +
  a running cluster; `javac` compile only).
- **`mvn package` never completed** (egress proxy blocks Maven's
  HTTP client — see §11).
- **Broker-failure demo never run** (Compose-only script).
- **Grafana alert rules never fired** (no Prometheus running).
- **Multi-broker replication / failover never tested** (single
  broker only; RF 1).
- Long-run behaviour (retention expiry, log compaction, large
  backlogs, rebalances under load) was not tested.

## Appendix — final file tree (12 Dec 2026, after cleanup)

```
  1006 ./.env.example
  2177 ./.github/workflows/ci.yml
   429 ./.gitignore
  7680 ./ARCHITECTURE.md
  2370 ./Makefile
  5008 ./README.md
 14232 ./VERIFICATION.md
  1917 ./connectors/README.md
   402 ./connectors/file-sink.json
   408 ./connectors/file-source.json
    43 ./consumers/__init__.py
  1326 ./consumers/common.py
  2564 ./consumers/dlq_consumer.py
  2999 ./consumers/inventory_consumer.py
  2155 ./consumers/notification_consumer.py
  2986 ./consumers/order_consumer.py
  3009 ./consumers/payment_consumer.py
  6380 ./consumers/retry_dlq.py
  2774 ./data/sample-events.jsonl
  2098 ./docker-compose.single.yml
  6232 ./docker-compose.yml
  5944 ./docs/CONSUMER_GUIDE.md
 16923 ./docs/INTERVIEW_QUESTIONS.md
  6204 ./docs/KAFKA_BASICS.md
  5254 ./docs/PRODUCER_GUIDE.md
  5135 ./docs/PROJECT_SETUP.md
  6406 ./docs/REAL_TIME_SCENARIOS.md
  6394 ./docs/TROUBLESHOOTING.md
  2063 ./infrastructure/create-topics.sh
  1180 ./infrastructure/healthcheck.sh
  1573 ./infrastructure/kraft/server-broker-1.properties
  1054 ./infrastructure/kraft/server-broker-2.properties
  1054 ./infrastructure/kraft/server-broker-3.properties
  2348 ./infrastructure/topics.md
  1663 ./monitoring/alerts/rules.yml
  1286 ./monitoring/grafana/dashboards/consumer-lag.json
  1432 ./monitoring/grafana/dashboards/kafka-overview.json
   209 ./monitoring/grafana/provisioning/dashboards/dashboard.yml
   159 ./monitoring/grafana/provisioning/datasources/prometheus.yml
  2669 ./monitoring/metrics_exporter.py
   917 ./monitoring/prometheus/prometheus.yml
    43 ./producers/__init__.py
  3659 ./producers/base_producer.py
  1046 ./producers/common.py
  2823 ./producers/event_producer.py
  4509 ./producers/generators.py
  2867 ./producers/transactions_demo.py
   146 ./pytest.ini
   128 ./requirements.txt
   641 ./schemas/avro/customer-event-v1.avsc
  1098 ./schemas/avro/customer-event-v2.avsc
   788 ./schemas/avro/order-event.avsc
   655 ./schemas/avro/payment-event.avsc
  2990 ./schemas/evolution_demo.py
   737 ./schemas/json/customer-event.json
  1049 ./schemas/json/order-event.json
   832 ./schemas/json/payment-event.json
  3317 ./schemas/schema_registry_client.py
  1769 ./scripts/broker-failure-demo.sh
   502 ./scripts/consume-demo.sh
  1595 ./scripts/demo.sh
   388 ./scripts/produce-demo.sh
  1027 ./scripts/reset.sh
  2980 ./scripts/validate_files.py
  1121 ./scripts/verify-setup.sh
  2022 ./stream-processing/java/README.md
  2267 ./stream-processing/java/pom.xml
  6525 ./stream-processing/java/src/main/java/com/eventsphere/OrderEnrichmentStream.java
  8328 ./stream-processing/stream_app.py
   183 ./tests/conftest.py
  7993 ./tests/integration/test_kafka_flow.py
  2782 ./tests/unit/test_generators.py
  2465 ./tests/unit/test_producer.py
  4732 ./tests/unit/test_retry_dlq.py
  2805 ./tests/unit/test_schemas.py
  3205 ./tests/unit/test_stream_logic.py
218079 total
```

Total files: 76
Total bytes (including this appendix): 220976
