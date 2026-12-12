"""Schema evolution demo: v1 producer + v2 consumer, local validation.

Demonstrates BACKWARD compatibility:
  1. A v1 customer record validates against the v1 schema.
  2. A v2 record (with the new optional fields) validates against v2.
  3. A v1 record ALSO validates against v2 — the new fields have
     defaults, so old data reads fine under the new schema.
  4. A v2 record WITHOUT the new fields still validates against v2
     (defaults fill in), which is what lets old consumers keep working
     while producers roll forward.

If a Schema Registry is reachable, the demo also registers v1, then v2,
and asks the registry whether v2 is BACKWARD compatible. If not, it
prints the local-fallback results instead of failing.

Run:  python schemas/evolution_demo.py [--registry-url URL]
"""

import argparse
import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producers.generators import generate_event  # noqa: E402
from schemas.schema_registry_client import (  # noqa: E402
    SchemaRegistryClient, SchemaRegistryUnavailable, avro_schema_path,
    load_avro_schema, validate_avro_local)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Schema evolution demo.")
    parser.add_argument("--registry-url", default=None)
    args = parser.parse_args(argv)

    v1 = load_avro_schema(avro_schema_path("customer-event-v1.avsc"))
    v2 = load_avro_schema(avro_schema_path("customer-event-v2.avsc"))
    rng = random.Random(42)

    v1_record = generate_event("customer", rng, 1)
    v2_record = dict(v1_record, loyalty_points=120, preferred_language="te")
    v1_as_v2 = dict(v1_record)  # old record, no new fields

    print("v1 record validates against v1 schema:",
          validate_avro_local(v1, v1_record))
    print("v2 record validates against v2 schema:",
          validate_avro_local(v2, v2_record))
    print("v1 record validates against v2 schema (backward compat):",
          validate_avro_local(v2, v1_as_v2))

    # Show the default-filled view: fastavro parses with defaults when a
    # reader schema is applied; here we simply show the v2 fields/defaults.
    v2_fields = {f["name"]: f.get("default", "<required>") for f in v2["fields"]}
    print("v2 fields and defaults:", json.dumps(v2_fields, indent=None))

    client = SchemaRegistryClient(args.registry_url)
    try:
        registered_v1 = client.register("customers-value", v1)
        print("registry: registered v1 ->", registered_v1)
        compatible = client.check_compatibility("customers-value", v2)
        print("registry: v2 BACKWARD compatible with v1:", compatible)
        registered_v2 = client.register("customers-value", v2)
        print("registry: registered v2 ->", registered_v2)
    except SchemaRegistryUnavailable as exc:
        print(f"registry: unavailable ({exc}) — local validation above is the result.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
