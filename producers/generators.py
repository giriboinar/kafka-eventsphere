"""Realistic, deterministic event generators (no external services needed).

Every generator takes a ``random.Random`` instance and a sequence number, so
``--seed`` reproduces the exact same event stream. Event ids are derived
from the seeded RNG (uuid5-style via getrandbits), never from wall-clock
randomness, which keeps unit tests deterministic.
"""

import uuid
from datetime import datetime, timedelta, timezone

FIRST_NAMES = ["Asha", "Rahul", "Priya", "Arjun", "Meera", "Vikram",
               "Divya", "Kiran", "Anita", "Ravi", "Sneha", "Manoj"]
LAST_NAMES = ["Sharma", "Patel", "Iyer", "Reddy", "Khan", "Gupta",
              "Nair", "Das", "Kulkarni", "Verma", "Joshi", "Rao"]
CITIES = ["Bengaluru", "Hyderabad", "Mumbai", "Chennai", "Pune", "Kochi",
          "Delhi", "Kolkata", "Jaipur", "Mysuru"]
TIERS = ["free", "standard", "premium"]
PRODUCTS = [
    ("P1001", "Wireless Mouse", 799),
    ("P1002", "Mechanical Keyboard", 3499),
    ("P1003", "USB-C Hub", 1899),
    ("P1004", "Laptop Stand", 1299),
    ("P1005", "Noise-Cancelling Headphones", 8999),
    ("P1006", "Webcam HD", 2499),
]
WAREHOUSES = ["BLR-WH-1", "HYD-WH-2", "BOM-WH-1"]
PAYMENT_METHODS = ["UPI", "CARD", "NETBANKING", "WALLET"]
CURRENCIES = ["INR"]
BASE_TIME = datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc)


def _event_id(rng):
    return str(uuid.UUID(int=rng.getrandbits(128)))


def _ts(seq):
    return (BASE_TIME + timedelta(seconds=seq)).isoformat().replace("+00:00", "Z")


def make_customer_event(rng, seq):
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    customer_id = f"CUST-{rng.randint(1000, 9999)}"
    return {
        "event_id": _event_id(rng),
        "event_type": rng.choice(["customer_signed_up", "customer_profile_updated"]),
        "customer_id": customer_id,
        "name": f"{first} {last}",
        "email": f"{first.lower()}.{last.lower()}{rng.randint(1, 99)}@example.com",
        "city": rng.choice(CITIES),
        "tier": rng.choice(TIERS),
        "timestamp": _ts(seq),
    }


def make_payment_event(rng, seq):
    return {
        "event_id": _event_id(rng),
        "event_type": rng.choice(["payment_attempted", "payment_authorised",
                                  "payment_settled", "payment_failed"]),
        "payment_id": f"PAY-{rng.randint(100000, 999999)}",
        "order_id": f"ORD-{rng.randint(10000, 99999)}",
        "customer_id": f"CUST-{rng.randint(1000, 9999)}",
        "amount": round(rng.uniform(99, 25000), 2),
        "currency": rng.choice(CURRENCIES),
        "method": rng.choice(PAYMENT_METHODS),
        "timestamp": _ts(seq),
    }


def make_order_event(rng, seq):
    items = []
    total = 0.0
    for _ in range(rng.randint(1, 3)):
        sku, name, price = rng.choice(PRODUCTS)
        qty = rng.randint(1, 3)
        items.append({"sku": sku, "name": name, "unit_price": price, "quantity": qty})
        total += price * qty
    return {
        "event_id": _event_id(rng),
        "event_type": rng.choice(["order_placed", "order_updated"]),
        "order_id": f"ORD-{rng.randint(10000, 99999)}",
        "customer_id": f"CUST-{rng.randint(1000, 9999)}",
        "items": items,
        "total_amount": round(total, 2),
        "currency": "INR",
        "channel": rng.choice(["web", "mobile", "store"]),
        "timestamp": _ts(seq),
    }


def make_inventory_event(rng, seq):
    sku, name, _ = rng.choice(PRODUCTS)
    return {
        "event_id": _event_id(rng),
        "event_type": rng.choice(["stock_restocked", "stock_reserved", "stock_shipped"]),
        "product_id": sku,
        "product_name": name,
        "warehouse": rng.choice(WAREHOUSES),
        "quantity_change": rng.choice([-5, -3, -1, 1, 5, 10, 25]),
        "stock_level": rng.randint(0, 500),
        "timestamp": _ts(seq),
    }


GENERATORS = {
    "customer": make_customer_event,
    "payment": make_payment_event,
    "order": make_order_event,
    "inventory": make_inventory_event,
}

TOPICS = {
    "customer": "customers",
    "payment": "payments",
    "order": "orders",
    "inventory": "inventory",
}

KEY_FIELDS = {
    "customer": "customer_id",
    "payment": "customer_id",
    "order": "order_id",
    "inventory": "product_id",
}


def generate_event(event_type, rng, seq):
    """Build one event dict for the given type ('customer'|'payment'|'order'|'inventory')."""
    if event_type not in GENERATORS:
        raise ValueError(f"unknown event_type: {event_type!r}")
    return GENERATORS[event_type](rng, seq)
