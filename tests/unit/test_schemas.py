"""Unit tests: schema files (Avro + JSON Schema) and evolution rules."""

import glob
import json
import os

import pytest
from jsonschema import Draft7Validator

from schemas.schema_registry_client import (
    avro_schema_path, json_schema_path, load_avro_schema, load_json_schema,
    validate_avro_local)

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.mark.unit
def test_all_avro_files_parse_and_have_required_keys():
    for path in glob.glob(os.path.join(ROOT, "schemas", "avro", "*.avsc")):
        with open(path, encoding="utf-8") as fh:
            schema = json.load(fh)
        assert schema["name"]
        assert schema["namespace"] == "com.eventsphere"
        assert isinstance(schema["fields"], list) and schema["fields"]
        assert all("name" in f and "type" in f for f in schema["fields"])


@pytest.mark.unit
def test_all_json_schemas_are_valid_draft7():
    for path in glob.glob(os.path.join(ROOT, "schemas", "json", "*.json")):
        schema = load_json_schema(path)
        Draft7Validator.check_schema(schema)


@pytest.mark.unit
def test_customer_v2_adds_only_optional_fields_with_defaults():
    v1 = load_avro_schema(avro_schema_path("customer-event-v1.avsc"))
    v2 = load_avro_schema(avro_schema_path("customer-event-v2.avsc"))
    v1_names = [f["name"] for f in v1["fields"]]
    v2_names = [f["name"] for f in v2["fields"]]
    assert v2_names[:len(v1_names)] == v1_names  # no reorder, no removal
    new_fields = [f for f in v2["fields"] if f["name"] not in v1_names]
    assert {f["name"] for f in new_fields} == {"loyalty_points", "preferred_language"}
    for field in new_fields:
        assert "default" in field  # backward compatible: old data reads fine


@pytest.mark.unit
def test_v1_record_validates_against_v2_schema():
    v2 = load_avro_schema(avro_schema_path("customer-event-v2.avsc"))
    v1_record = {
        "event_id": "e1", "event_type": "customer_signed_up",
        "customer_id": "CUST-1", "name": "Asha Sharma",
        "email": "asha@example.com", "city": "Bengaluru",
        "tier": "premium", "timestamp": "2026-12-12T00:00:01Z",
    }
    assert validate_avro_local(v2, v1_record) is True


@pytest.mark.unit
def test_v2_record_with_new_fields_validates():
    v2 = load_avro_schema(avro_schema_path("customer-event-v2.avsc"))
    record = {
        "event_id": "e1", "event_type": "customer_signed_up",
        "customer_id": "CUST-1", "name": "Asha Sharma",
        "email": "asha@example.com", "city": "Bengaluru",
        "tier": "premium", "timestamp": "2026-12-12T00:00:01Z",
        "loyalty_points": 120, "preferred_language": "te",
    }
    assert validate_avro_local(v2, record) is True
    bad = dict(record, tier="diamond")
    assert validate_avro_local(v2, bad) is False
