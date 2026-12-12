# Project Setup

## Prerequisites

| Tool | Version used | Install (Ubuntu) |
|---|---|---|
| Python | 3.12.3 | preinstalled |
| pip / venv | pip 24.0 | `apt-get install -y python3-venv python3-pip` |
| OpenJDK | 17.0.21 | `apt-get install -y openjdk-17-jdk` |
| Apache Kafka | 3.8.0 (binary, Scala 2.13) | download from archive.apache.org |
| Maven | 3.8.7 (Java module only) | `apt-get install -y maven` |
| Docker + Compose | — | only for the Compose stack (not available in the build sandbox) |

## Setup ante enti? (తెలుగులో)

ముందు Java, Kafka ఇన్‌స్టాల్ చేయండి. తర్వాత Python virtual
environment తయారు చేసి, అవసరమైన packages ఇన్‌స్టాల్ చేయండి.
చివరగా Kafka broker స్టార్ట్ చేసి, topics తయారు చేయండి. అంతే —
ప్రాజెక్ట్ రన్ చేయడానికి సిద్ధం.

## 1. Install Java and Kafka

```bash
sudo apt-get update
sudo apt-get install -y openjdk-17-jdk
java -version   # openjdk version "17.0.21"

cd /tmp
curl -O https://archive.apache.org/dist/kafka/3.8.0/kafka_2.13-3.8.0.tgz
tar -xzf kafka_2.13-3.8.0.tgz
sudo mv kafka_2.13-3.8.0 /opt/kafka
/opt/kafka/bin/kafka-topics.sh --version   # 3.8.0
```

## 2. Start a single-node KRaft broker

```bash
export KAFKA_OPTS="-Djava.net.preferIPv4Stack=true"   # see TROUBLESHOOTING #1
export KAFKA_HEAP_OPTS="-Xmx256M"

CLUSTER_ID=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
echo "$CLUSTER_ID" > /tmp/kafka_cluster_id.txt

/opt/kafka/bin/kafka-storage.sh format \
  -t "$CLUSTER_ID" -c /opt/kafka/config/kraft/server.properties \
  --ignore-formatted

nohup /opt/kafka/bin/kafka-server-start.sh \
  /opt/kafka/config/kraft/server.properties \
  > /tmp/kafka-broker.log 2>&1 &
echo $! > /tmp/kafka-broker.pid
```

The stock `server.properties` was used with two small changes for
the sandbox run: `num.network.threads=2`, `num.io.threads=2`, and
`log.retention.hours=1`. Wait until the port accepts connections:

```bash
for i in $(seq 1 30); do
  (exec 3<>"/dev/tcp/127.0.0.1/9092") 2>/dev/null && break
  sleep 1
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

The broker used in verification logged `Kafka Server started`
and listened on `0.0.0.0:9092` (PLAINTEXT) and `0.0.0.0:9093`
(CONTROLLER). Stop it cleanly at the end:

```bash
kill "$(cat /tmp/kafka-broker.pid)"
# wait for the process to exit, then confirm: ps aux | grep -i kafka
```

## 3. Python environment

```bash
cd /path/to/kafka-eventsphere
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Pinned versions (12 Dec 2026):

```
kafka-python==3.0.13
pytest==9.2.0
jsonschema==4.26.0
requests==2.34.2
fastavro==1.14.0
prometheus_client==0.26.0
PyYAML==6.0.4
```

The `.venv` directory is git-ignored and must not be committed.
Recreate it with `make install` on a fresh checkout.

## 4. Create topics

```bash
# Single broker: RF must be 1
PARTITIONS=3 REPLICATION_FACTOR=1 ./infrastructure/create-topics.sh
# Compose stack: defaults PARTITIONS=3 REPLICATION_FACTOR=3 apply
```

Created: `customers`, `payments`, `orders`, `inventory`,
`orders-enriched`, `payments-aggregated`, `orders-retry`,
`payments-retry`, `inventory-retry`, `orders-dlq`, `payments-dlq`,
`customers-dlq`, `inventory-dlq` (13 topics).

## 5. Verify the setup

```bash
./scripts/verify-setup.sh
```

Expected (all OK, exit 0):

```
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
```

## 6. Run the demo

```bash
./scripts/demo.sh
```

Creates topics if missing, produces 50 events, runs the order and
payment consumers, then prints offsets and consumer-group status.

## 7. Docker Compose stack (needs Docker)

```bash
cp .env.example .env   # edit CLUSTER_ID (one shared value) if you like
docker compose up -d
docker compose ps
```

Services: 3 KRaft brokers, Schema Registry (:8081), Kafka Connect
(:8083), kafbat-ui (:8080), kafka-exporter (:9308), Prometheus
(:9090), Grafana (:3000). Single-broker profile:

```bash
docker compose -f docker-compose.yml -f docker-compose.single.yml up -d
```

**Status in the build environment:** Docker was not available, so
the Compose files were validated for YAML correctness and env-var
defaults only — never container-run. See `VERIFICATION.md`.

## 8. Environment variables

All tunables live in `.env.example` (placeholders only, no real
secrets). The important ones:

| Variable | Default | Meaning |
|---|---|---|
| `BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address for Python code |
| `KAFKA_BIN` | `/opt/kafka/bin` | Kafka shell tools |
| `KAFKA_OPTS` | `-Djava.net.preferIPv4Stack=true` | JVM flag (see TROUBLESHOOTING) |
| `PARTITIONS` / `REPLICATION_FACTOR` | `3` / `3` | Topic creation |
| `CLUSTER_ID` | random uuid | KRaft cluster id (Compose) |
| `METRICS_PORT` | `8000` | Prometheus exporter port |
