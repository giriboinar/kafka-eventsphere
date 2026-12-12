"""Unit tests: stream filter/aggregate logic (pure functions)."""

import importlib.util
import os

import pytest

# stream-processing/ has a hyphen, so it is not an importable package name;
# load stream_app.py by file path (the module itself only needs repo root).
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_spec = importlib.util.spec_from_file_location(
    "stream_app", os.path.join(_ROOT, "stream-processing", "stream_app.py"))
stream_app = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(stream_app)

PaymentAggregator = stream_app.PaymentAggregator
aggregate_payments = stream_app.aggregate_payments
enrich_order = stream_app.enrich_order
is_high_value_order = stream_app.is_high_value_order
parse_event_time = stream_app.parse_event_time
window_start = stream_app.window_start


def payment(customer, amount, ts):
    return {"customer_id": customer, "amount": amount, "timestamp": ts}


@pytest.mark.unit
def test_high_value_threshold_boundary():
    assert is_high_value_order({"total_amount": 1000.01}) is True
    assert is_high_value_order({"total_amount": 1000.0}) is False
    assert is_high_value_order({"total_amount": 999.99}) is False
    assert is_high_value_order({"total_amount": "bad"}) is False
    assert is_high_value_order({}) is False
    assert is_high_value_order({"total_amount": 5000}, threshold=10000) is False


@pytest.mark.unit
def test_enrich_order_adds_flag_and_preserves_fields():
    enriched = enrich_order({"order_id": "ORD-1", "total_amount": 2000})
    assert enriched["high_value"] is True
    assert enriched["order_id"] == "ORD-1"
    assert "enrichment" in enriched


@pytest.mark.unit
def test_window_start_truncates_to_minute():
    assert window_start(1700000061, 60) == 1700000040
    assert window_start(1700000040, 60) == 1700000040


@pytest.mark.unit
def test_parse_event_time_iso_zulu():
    assert parse_event_time({"timestamp": "2026-12-12T00:01:00Z"}) == 1797033660.0


@pytest.mark.unit
def test_aggregate_payments_sums_per_customer_window():
    events = [
        payment("CUST-1", 100.0, "2026-12-12T00:00:10Z"),
        payment("CUST-1", 50.5, "2026-12-12T00:00:40Z"),
        payment("CUST-1", 25.0, "2026-12-12T00:01:05Z"),
        payment("CUST-2", 10.0, "2026-12-12T00:00:20Z"),
    ]
    totals = aggregate_payments(events)
    assert len(totals) == 3
    w0 = window_start(parse_event_time(events[0]))
    w1 = window_start(parse_event_time(events[2]))
    assert totals[("CUST-1", w0)] == {"total_amount": 150.5, "count": 2}
    assert totals[("CUST-1", w1)] == {"total_amount": 25.0, "count": 1}
    assert totals[("CUST-2", w0)] == {"total_amount": 10.0, "count": 1}


@pytest.mark.unit
def test_aggregator_flushes_only_due_windows():
    agg = PaymentAggregator(window_seconds=60)
    agg.add(payment("CUST-1", 10.0, "2026-12-12T00:00:10Z"))
    assert agg.due_windows() == []
    agg.add(payment("CUST-1", 20.0, "2026-12-12T00:01:10Z"))
    due = agg.due_windows()
    assert len(due) == 1
    flushed = agg.flush(due)
    assert flushed[0]["total_amount"] == 10.0
    assert flushed[0]["payment_count"] == 1
    assert len(agg.buckets) == 1  # the open window remains
