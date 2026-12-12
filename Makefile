# Kafka EventSphere — Makefile
# Every target is safe to re-run. Python targets use the project venv.

VENV ?= .venv
PY := $(VENV)/bin/python
PIP := $(VENV)/bin/pip
BOOTSTRAP ?= localhost:9092

.PHONY: help venv install topics produce consume-orders consume-all streams \
        metrics test test-integration check compose-up compose-down clean

help: ## Show this help
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

venv: ## Create the Python virtual environment
	python3 -m venv $(VENV)

install: venv ## Install Python dependencies into the venv
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements.txt

topics: ## Create all EventSphere topics (PARTITIONS/RF overridable)
	PARTITIONS=$${PARTITIONS:-3} REPLICATION_FACTOR=$${REPLICATION_FACTOR:-3} \
		BOOTSTRAP_SERVERS=$(BOOTSTRAP) ./infrastructure/create-topics.sh

produce: ## Produce demo events (COUNT=50 RATE=10): make produce COUNT=50
	$(PY) -m producers.event_producer --bootstrap-servers $(BOOTSTRAP) \
		--count $${COUNT:-50} --rate $${RATE:-10}

consume-orders: ## Consume the orders topic (manual commit)
	$(PY) -m consumers.order_consumer --bootstrap-servers $(BOOTSTRAP)

consume-all: ## Consume all four main topics briefly (see scripts/consume-demo.sh)
	./scripts/consume-demo.sh

streams: ## Run the Python stream-processing app
	$(PY) stream-processing/stream_app.py --bootstrap-servers $(BOOTSTRAP)

metrics: ## Start the Prometheus metrics exporter on :8000
	$(PY) monitoring/metrics_exporter.py --port $${METRICS_PORT:-8000}

test: ## Run unit tests (mocked Kafka clients, no broker needed)
	$(VENV)/bin/pytest -m "unit or not kafka" -v

test-integration: ## Run integration tests against a LIVE broker on $(BOOTSTRAP)
	BOOTSTRAP_SERVERS=$(BOOTSTRAP) $(VENV)/bin/pytest -m kafka -v

check: ## Byte-compile all Python + validate YAML/JSON files
	$(PY) -m compileall -q producers consumers stream-processing schemas monitoring scripts tests
	$(PY) scripts/validate_files.py

compose-up: ## Start the 3-broker Docker Compose stack
	docker compose up -d

compose-down: ## Stop the Docker Compose stack (keeps volumes)
	docker compose down

clean: ## Remove caches and runtime artefacts (never touches .venv data dirs)
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
	rm -rf .pytest_cache data/sink-output
