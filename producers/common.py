"""Shared producer helpers: bootstrap config and JSON serialisation."""

import json
import os


def bootstrap_servers(explicit=None):
    """Resolve bootstrap servers: explicit arg > env > localhost default."""
    if explicit:
        return explicit
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def json_serializer(obj):
    """Serialize an event dict to UTF-8 JSON bytes (datetimes become str)."""
    return json.dumps(obj, default=str).encode("utf-8")


def json_deserializer(data):
    """Deserialize UTF-8 JSON bytes back to a dict.

    Malformed payloads do NOT crash the consumer: they come back as
    ``{"_raw": ..., "_deserialization_error": True}`` so the processing
    function can route them to the retry/DLQ flow like any other poison.
    """
    if data is None:
        return None
    try:
        return json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {"_raw": data.decode("utf-8", errors="replace"),
                "_deserialization_error": True}
