"""Schema Registry client + LOCAL validation fallback.

The Confluent Schema Registry REST API is used when a registry is
reachable (docker-compose profile, http://localhost:8081). When it is
NOT reachable — e.g. the single-node local broker run — the module
falls back to validating records locally:
  * Avro records: fastavro validation against the .avsc files.
  * JSON records: jsonschema Draft-7 validation against the .json files.

No live registry is required to run the demo or the tests.
"""

import json
import os

import requests
from fastavro.validation import validate as avro_validate
from jsonschema import Draft7Validator

HERE = os.path.dirname(os.path.abspath(__file__))


class SchemaRegistryUnavailable(Exception):
    """Raised when no Schema Registry answers at the configured URL."""


def load_avro_schema(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def load_json_schema(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def validate_avro_local(schema, record):
    """True when ``record`` conforms to the parsed Avro schema dict."""
    return bool(avro_validate(record, schema, strict=False, raise_errors=False))


def validate_json_local(schema, record):
    """True when ``record`` conforms to the JSON Schema dict (Draft 7)."""
    validator = Draft7Validator(schema)
    return not list(validator.iter_errors(record))


class SchemaRegistryClient:
    """Minimal Confluent Schema Registry REST client (subjects/versions)."""

    def __init__(self, base_url=None, timeout=5):
        self.base_url = (base_url or os.environ.get(
            "SCHEMA_REGISTRY_URL", "http://localhost:8081")).rstrip("/")
        self.timeout = timeout

    def _request(self, method, path, payload=None):
        url = f"{self.base_url}{path}"
        try:
            resp = requests.request(method, url, json=payload, timeout=self.timeout)
        except requests.RequestException as exc:
            raise SchemaRegistryUnavailable(
                f"no Schema Registry at {self.base_url}: {exc}") from exc
        if resp.status_code >= 400:
            raise SchemaRegistryUnavailable(
                f"registry error {resp.status_code} for {method} {path}: {resp.text[:200]}")
        return resp.json()

    def register(self, subject, schema, schema_type="AVRO"):
        """Register a schema dict under ``subject``; returns the version id."""
        payload = {"schema": json.dumps(schema), "schemaType": schema_type}
        return self._request("POST", f"/subjects/{subject}/versions", payload)

    def get_latest(self, subject):
        """Return the latest registered schema version for ``subject``."""
        return self._request("GET", f"/subjects/{subject}/versions/latest")

    def check_compatibility(self, subject, schema, schema_type="AVRO"):
        """True when ``schema`` is compatible with the latest version."""
        payload = {"schema": json.dumps(schema), "schemaType": schema_type}
        result = self._request(
            "POST", f"/compatibility/subjects/{subject}/versions/latest", payload)
        return bool(result.get("is_compatible"))


def avro_schema_path(name):
    return os.path.join(HERE, "avro", name)


def json_schema_path(name):
    return os.path.join(HERE, "json", name)
