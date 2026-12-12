"""Validate every YAML/JSON/Avro file in the repo (used by `make check` + CI).

Checks:
  * all *.yml / *.yaml parse as YAML
  * all *.json parse as JSON
  * all *.avsc parse as JSON and have name/namespace/fields
  * all JSON Schema files pass Draft-7 meta-validation
  * Prometheus rule file has the groups/rules shape
Exits non-zero on the first problem class, printing every error found.
"""

import glob
import json
import os
import sys

import yaml
from jsonschema import Draft7Validator

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKIP_DIRS = {".venv", ".git", "__pycache__", ".pytest_cache", "target"}


def iter_files(pattern):
    for path in glob.glob(os.path.join(ROOT, "**", pattern), recursive=True):
        if any(part in SKIP_DIRS for part in path.split(os.sep)):
            continue
        yield path


def main():
    errors = []

    for path in sorted(iter_files("*.yml")) + sorted(iter_files("*.yaml")):
        try:
            with open(path, encoding="utf-8") as fh:
                yaml.safe_load(fh)
        except yaml.YAMLError as exc:
            errors.append(f"YAML {path}: {exc}")

    for path in sorted(iter_files("*.json")):
        try:
            with open(path, encoding="utf-8") as fh:
                json.load(fh)
        except json.JSONDecodeError as exc:
            errors.append(f"JSON {path}: {exc}")

    for path in sorted(iter_files("*.avsc")):
        try:
            with open(path, encoding="utf-8") as fh:
                schema = json.load(fh)
            for key in ("name", "namespace", "fields"):
                if key not in schema:
                    errors.append(f"AVRO {path}: missing key {key!r}")
            if not isinstance(schema.get("fields"), list) or not schema["fields"]:
                errors.append(f"AVRO {path}: fields must be a non-empty list")
        except json.JSONDecodeError as exc:
            errors.append(f"AVRO {path}: {exc}")

    for path in sorted(glob.glob(os.path.join(ROOT, "schemas", "json", "*.json"))):
        with open(path, encoding="utf-8") as fh:
            schema = json.load(fh)
        try:
            Draft7Validator.check_schema(schema)
        except Exception as exc:  # noqa: BLE001 - report any meta-schema problem
            errors.append(f"JSON-SCHEMA {path}: {exc}")

    rules_path = os.path.join(ROOT, "monitoring", "alerts", "rules.yml")
    with open(rules_path, encoding="utf-8") as fh:
        rules = yaml.safe_load(fh)
    groups = rules.get("groups", [])
    if not groups or not all("rules" in g for g in groups):
        errors.append("PROMETHEUS rules.yml: expected groups with rules")

    if errors:
        print("\n".join(errors))
        return 1
    print(f"validate_files: OK "
          f"({len(list(iter_files('*.yml')))} yaml, "
          f"{len(list(iter_files('*.json')))} json, "
          f"{len(list(iter_files('*.avsc')))} avro checked)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
