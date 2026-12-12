# Kafka Streams (Java) module

Durable, exactly-once stream processing with Kafka Streams 3.8.0 on
Java 17. This is the production-grade counterpart of the teaching
implementation in `../stream_app.py` (which keeps aggregation state in
memory and loses open windows on restart).

## Topology

1. `orders` → filter `total_amount > threshold` (default 1000) → add
   `high_value: true` → `orders-enriched` (key preserved: `order_id`).
2. `payments` → `groupByKey` (key = `customer_id`) → 60-second tumbling
   window aggregate (sum + count) → `payments-aggregated`.

State is held in RocksDB state stores managed by Kafka Streams, with
changelog topics for fault tolerance. `EXACTLY_ONCE_V2` processing
guarantee is enabled.

## Build & run

```bash
# Requires Maven 3.8+ and JDK 17 (install: apt-get install -y maven)
cd stream-processing/java
mvn -q package
java -jar target/kafka-streams-app-1.0.0.jar [bootstrap-servers] [threshold]
```

Example:

```bash
java -jar target/kafka-streams-app-1.0.0.jar localhost:9092 1000
```

## Verification status

On the build machine (Ubuntu 24.04, JDK 17, Maven 3.8.7, 12 Dec 2026)
`mvn compile` could NOT reach Maven Central: the sandbox egress proxy
answers Maven's HTTP client with an invalid HTTP response
(`ClientProtocolException: The server failed to respond with a valid
HTTP response`), even with proxy credentials configured. The code was
instead compiled successfully with `javac` against the exact
Kafka 3.8.0 jars shipped in the broker distribution:

```bash
javac -cp "/opt/kafka/libs/kafka-streams-3.8.0.jar:..."
      -d /tmp/java-classes OrderEnrichmentStream.java
# -> JAVAC_OK, OrderEnrichmentStream.class produced
```

So: **Java source verified to compile; the Maven build itself was NOT
run to completion in this environment.** On a machine with direct
Maven Central access, `mvn package` is the expected path. The Python
stream app (`../stream_app.py`) is verified against the live broker
regardless. See `VERIFICATION.md` at the repository root.
