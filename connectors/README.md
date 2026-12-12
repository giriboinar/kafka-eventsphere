# Kafka Connect — file source & sink (no database required)

These two built-in connectors demonstrate Kafka Connect with plain
files. They only run against the Docker Compose stack, where the
`connect` service mounts `./data` at `/data`.

## What they do

- **FileStreamSource** (`file-source.json`): tails
  `/data/sample-events.jsonl` (mounted from `./data/sample-events.jsonl`)
  and publishes each line as a record to the `raw-file-events` topic.
- **FileStreamSink** (`file-sink.json`): consumes the `orders` topic
  and appends each record to `/data/sink-output/orders-sink.txt`
  (mounted from `./data/sink-output/` on the host).

## Deploy (Connect REST API)

```bash
# Start the stack first
docker compose up -d connect

# Create the connectors
curl -s -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  --data @connectors/file-source.json

curl -s -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  --data @connectors/file-sink.json

# Check status
curl -s http://localhost:8083/connectors | python3 -m json.tool
curl -s http://localhost:8083/connectors/eventsphere-file-source/status | python3 -m json.tool
```

## Verify

```bash
# Lines appear in the topic:
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic raw-file-events --from-beginning --max-messages 5

# Orders land in the sink file:
cat data/sink-output/orders-sink.txt
```

## Notes

- `FileStreamSource`/`FileStreamSink` are demo connectors. For
  production sources (JDBC, Debezium, S3) install the matching
  connector plugin into the Connect worker's plugin path — no database
  is required for anything in this repository.
- The sink file must exist before the sink connector starts in some
  Connect versions; the compose `connect` service creates
  `./data/sink-output/` via the mounted volume, and the sink creates
  the file on first write.
