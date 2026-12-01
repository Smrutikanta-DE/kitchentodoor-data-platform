"""
KitchenToDoor order event generator (batch mode: one file per day).

Simulates the KitchenToDoor ordering app. Each order moves through its
lifecycle (PLACED -> ACCEPTED -> PREPARED -> PICKED_UP -> DELIVERED, or is
CANCELLED before pickup) and every step becomes one JSON event.

It also injects the data quality issues listed in
data_contracts/order_events_contract.md, so the Silver layer has real
problems to solve.

Output: generator/output/order_events_YYYY-MM-DD.jsonl
(one file per day, one JSON event per line; events go into the file of the
day they ARRIVE, so late events can land in the next day's file)

Uses only Python's built-in libraries: nothing to install.

Usage (from the project root):
    python generator/order_event_generator.py
    python generator/order_event_generator.py --days 7 --orders-per-day 300 --seed 42
"""

import argparse
import json
import random
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# 1. Settings: allowed values and data quality rates, taken from the contract
# ---------------------------------------------------------------------------

SCHEMA_VERSION = "1.0"

CITIES = ["Bhubaneswar", "Bengaluru", "Hyderabad", "Pune", "Kolkata"]
PAYMENT_METHODS = ["UPI", "CARD", "COD", "WALLET"]
CANCEL_REASONS = ["CUSTOMER_CHANGED_MIND", "RESTAURANT_BUSY", "PAYMENT_FAILED", "NO_RIDER"]

RESTAURANTS = [f"REST-{i:04d}" for i in range(1, 41)]          # REST-0001 .. REST-0040
RIDERS = [f"RIDER-{i:04d}" for i in range(1, 121)]            # RIDER-0001 .. RIDER-0120
# Menu items ITEM-0001 .. ITEM-0200, each with a fixed price in INR (60 to 450)
MENU = {f"ITEM-{i:04d}": float(random.Random(i).randrange(60, 451, 5)) for i in range(1, 201)}

CANCELLATION_RATE = 0.08          # 8% of orders get cancelled before pickup

DUPLICATE_RATE = 0.02             # same event sent twice
LATE_EVENT_RATE = 0.03            # event arrives 5-30 minutes after it happened
MISSING_CITY_RATE = 0.01          # city is empty
BAD_AMOUNT_RATE = 0.01            # order_amount negative or not matching the items
UNKNOWN_EVENT_TYPE_RATE = 0.005   # event_type not in the contract

# How long each step takes after the previous one, in minutes (min, max)
STEP_DELAYS = {
    "ORDER_ACCEPTED": (1, 3),
    "ORDER_PREPARED": (10, 25),
    "ORDER_PICKED_UP": (3, 10),
    "ORDER_DELIVERED": (15, 40),
}
LIFECYCLE = ["ORDER_PLACED", "ORDER_ACCEPTED", "ORDER_PREPARED", "ORDER_PICKED_UP", "ORDER_DELIVERED"]

# More orders at lunch and dinner time. Hour of day (IST) -> relative weight
HOUR_WEIGHTS = {h: 1 for h in range(24)}
HOUR_WEIGHTS.update({12: 5, 13: 6, 14: 4, 19: 5, 20: 7, 21: 6, 22: 3})
for h in range(1, 7):
    HOUR_WEIGHTS[h] = 0.2  # very few orders late at night

IST = timezone(timedelta(hours=5, minutes=30))


# ---------------------------------------------------------------------------
# 2. Helpers
# ---------------------------------------------------------------------------

def iso(ts: datetime) -> str:
    """Format a time as ISO-8601 in UTC, e.g. 2026-11-29T14:05:22Z."""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def random_order_time(day: date) -> datetime:
    """Pick a realistic order time on the given day (busier at lunch and dinner)."""
    hour = random.choices(list(HOUR_WEIGHTS), weights=list(HOUR_WEIGHTS.values()))[0]
    return datetime(day.year, day.month, day.day, hour, tzinfo=IST) + timedelta(seconds=random.uniform(0, 3600))


def base_event(event_type: str, ts: datetime, order: dict) -> dict:
    """Fields every event has, in contract order. Optional fields start empty (None)."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_ts": iso(ts),
        "schema_version": SCHEMA_VERSION,
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "restaurant_id": order["restaurant_id"],
        "rider_id": None,
        "city": order["city"],
        "items": None,
        "order_amount": None,
        "delivery_fee": None,
        "payment_method": None,
        "cancel_reason": None,
    }


def new_order(order_number: int) -> dict:
    """Create the basic facts of one order."""
    item_ids = random.sample(list(MENU), k=random.randint(1, 4))
    items = [
        {"item_id": item_id, "quantity": random.randint(1, 3), "unit_price": MENU[item_id]}
        for item_id in item_ids
    ]
    return {
        "order_id": f"ORD-{order_number:08d}",
        "customer_id": f"CUST-{random.randint(1, 5000):06d}",
        "restaurant_id": random.choice(RESTAURANTS),
        "rider_id": random.choice(RIDERS),
        "city": random.choice(CITIES),
        "items": items,
        "order_amount": round(sum(i["quantity"] * i["unit_price"] for i in items), 2),
        "delivery_fee": float(random.choice([0, 20, 30, 40, 50])),
        "payment_method": random.choice(PAYMENT_METHODS),
    }


# ---------------------------------------------------------------------------
# 3. Build the clean events for one order
# ---------------------------------------------------------------------------

def order_events(order: dict, placed_at: datetime) -> list:
    """Walk one order through its lifecycle and return its events."""
    # Decide up front whether, and after which step, the order is cancelled
    cancel_after = None
    if random.random() < CANCELLATION_RATE:
        cancel_after = random.choice(["ORDER_PLACED", "ORDER_ACCEPTED", "ORDER_PREPARED"])

    events = []
    ts = placed_at
    for step in LIFECYCLE:
        if step != "ORDER_PLACED":
            ts += timedelta(minutes=random.uniform(*STEP_DELAYS[step]))

        event = base_event(step, ts, order)
        if step == "ORDER_PLACED":
            event["items"] = order["items"]
            event["order_amount"] = order["order_amount"]
            event["delivery_fee"] = order["delivery_fee"]
            event["payment_method"] = order["payment_method"]
        if step in ("ORDER_PICKED_UP", "ORDER_DELIVERED"):
            event["rider_id"] = order["rider_id"]
        events.append((event, ts))

        if step == cancel_after:
            ts += timedelta(minutes=random.uniform(1, 5))
            cancelled = base_event("ORDER_CANCELLED", ts, order)
            cancelled["cancel_reason"] = random.choice(CANCEL_REASONS)
            events.append((cancelled, ts))
            break

    return events


# ---------------------------------------------------------------------------
# 4. Add the deliberate data quality problems
# ---------------------------------------------------------------------------

def inject_issues(events: list, stats: Counter) -> list:
    """
    Damage a small share of events, as described in the contract.
    Input and output are (event, arrival_time) pairs. arrival_time is when the
    event reaches us; for late events it is later than event_ts.
    """
    output = []
    for event, happened_at in events:
        arrival = happened_at

        if random.random() < MISSING_CITY_RATE:
            event["city"] = None
            stats["missing_city"] += 1

        if event["event_type"] == "ORDER_PLACED" and random.random() < BAD_AMOUNT_RATE:
            if random.random() < 0.5:
                event["order_amount"] = -event["order_amount"]                       # negative
            else:
                event["order_amount"] = round(event["order_amount"] + random.choice([50, 100, 150]), 2)  # mismatch
            stats["bad_amount"] += 1

        if event["event_type"] != "ORDER_PLACED" and random.random() < UNKNOWN_EVENT_TYPE_RATE:
            event["event_type"] = "ORDER_UPDATED"  # not allowed by the contract
            stats["unknown_event_type"] += 1

        if random.random() < LATE_EVENT_RATE:
            arrival = happened_at + timedelta(minutes=random.uniform(5, 30))
            stats["late"] += 1

        output.append((event, arrival))

        if random.random() < DUPLICATE_RATE:
            # Exactly the same event (same event_id) arrives a second time, a bit later
            output.append((dict(event), arrival + timedelta(seconds=random.uniform(1, 120))))
            stats["duplicate"] += 1

    return output


# ---------------------------------------------------------------------------
# 5. Main: generate several days of orders and write one file per day
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Generate KitchenToDoor order events, one file per day.")
    parser.add_argument("--days", type=int, default=3, help="how many days of data (ending yesterday)")
    parser.add_argument("--orders-per-day", type=int, default=200, help="orders per day")
    parser.add_argument("--seed", type=int, default=None, help="fixed seed gives the same data every run")
    parser.add_argument("--output-dir", default="generator/output", help="folder for the output files")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    yesterday = datetime.now(IST).date() - timedelta(days=1)
    first_day = yesterday - timedelta(days=args.days - 1)

    stats = Counter()
    all_events = []
    order_number = 0
    for d in range(args.days):
        day = first_day + timedelta(days=d)
        for _ in range(args.orders_per_day):
            order_number += 1
            order = new_order(order_number)
            all_events.extend(inject_issues(order_events(order, random_order_time(day)), stats))

    # Group events by the IST date they arrived, in arrival order
    all_events.sort(key=lambda pair: pair[1])
    files = defaultdict(list)
    for event, arrival in all_events:
        files[arrival.astimezone(IST).date()].append(event)

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"Writing files to {out_dir}/")
    for day, events in sorted(files.items()):
        path = out_dir / f"order_events_{day.isoformat()}.jsonl"
        with path.open("w", encoding="utf-8") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
        print(f"  {path.name}  {len(events)} events")

    # Summary, to check the output against the contract (like a test report)
    type_counts = Counter(event["event_type"] for event, _ in all_events)
    print(f"\nTotal: {len(all_events)} events for {order_number} orders")
    print("\nEvents by type:")
    for event_type, count in sorted(type_counts.items()):
        print(f"  {event_type:<18} {count}")
    print("\nDeliberate data quality issues:")
    for issue in ["duplicate", "late", "missing_city", "bad_amount", "unknown_event_type"]:
        print(f"  {issue:<18} {stats[issue]}")


if __name__ == "__main__":
    main()
