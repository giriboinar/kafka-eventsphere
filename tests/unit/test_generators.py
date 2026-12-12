"""Unit tests: event generators (deterministic, schema-conformant)."""

import json
import os
import random

import pytest

from producers.generators import GENERATORS, generate_event
from schemas.schema_registry_client import (
    avro_schema_path, json_schema_path, load_avro_schema, load_json_schema,
    validate_avro_local, validate_json_local)

EVENT_TYPES = ["customer", "payment", "order", "inventory"]
AVRO_FILES = {
    "customer": "customer-event-v1.avsc",
    "payment": "payment-event.avsc",
    "order": "order-event.avsc",
}
JSON_FILES = {
    "customer": "customer-event.json",
    "payment": "payment-event.json",
    "order": "order-event.json",
}


@pytest.mark.unit
def test_same_seed_reproduces_same_stream():
    rng1, rng2 = random.Random(42), random.Random(42)
    events1 = [generate_event("order", rng1, i) for i in range(10)]
    events2 = [generate_event("order", rng2, i) for i in range(10)]
    assert events1 == events2


@pytest.mark.unit
def test_different_seeds_differ():
    e1 = generate_event("payment", random.Random(1), 0)
    e2 = generate_event("payment", random.Random(2), 0)
    assert e1 != e2


@pytest.mark.unit
@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_generated_events_have_required_shape(event_type):
    event = generate_event(event_type, random.Random(7), 0)
    assert event["event_id"]
    assert event["event_type"]
    assert event["timestamp"].endswith("Z")


@pytest.mark.unit
def test_order_total_equals_item_sum():
    event = generate_event("order", random.Random(3), 0)
    expected = round(sum(i["unit_price"] * i["quantity"] for i in event["items"]), 2)
    assert event["total_amount"] == expected
    assert len(event["items"]) >= 1


@pytest.mark.unit
def test_unknown_event_type_raises():
    with pytest.raises(ValueError):
        generate_event("nope", random.Random(1), 0)


@pytest.mark.unit
@pytest.mark.parametrize("event_type", ["customer", "payment", "order"])
def test_generated_events_validate_against_json_schema(event_type):
    schema = load_json_schema(json_schema_path(JSON_FILES[event_type]))
    event = generate_event(event_type, random.Random(11), 5)
    assert validate_json_local(schema, event)


@pytest.mark.unit
@pytest.mark.parametrize("event_type", ["customer", "payment", "order"])
def test_generated_events_validate_against_avro_schema(event_type):
    schema = load_avro_schema(avro_schema_path(AVRO_FILES[event_type]))
    event = generate_event(event_type, random.Random(11), 5)
    assert validate_avro_local(schema, event)


@pytest.mark.unit
def test_inventory_event_validates_against_json_shape():
    event = generate_event("inventory", random.Random(5), 0)
    assert isinstance(event["quantity_change"], int)
    assert event["product_id"].startswith("P")
