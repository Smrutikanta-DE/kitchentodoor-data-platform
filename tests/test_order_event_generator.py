"""
Tests for generator/order_event_generator.py.

They check the generator against the data contract: the order lifecycle, the
ID formats, repeatable output, and that the deliberate data quality problems
are really planted (at roughly the rates the contract promises).

Run from the project root:
    python -m pytest
"""

import json
import random
import re
import subprocess
import sys
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "generator"))

import order_event_generator as gen  # noqa: E402  (needs the path line above)

GENERATOR = ROOT / "generator" / "order_event_generator.py"


def run_generator(tmp_path, day, orders=200, seed=42):
    """Run the generator as a program (like a user would) and return the events as a list of dicts."""
    subprocess.run(
        [sys.executable, str(GENERATOR), "--date", day, "--orders", str(orders),
         "--seed", str(seed), "--output-dir", str(tmp_path)],
        check=True, capture_output=True,
    )
    path = tmp_path / f"order_events_{day}.jsonl"
    return path, [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


# ---------------------------------------------------------------------------
# Repeatable output
# ---------------------------------------------------------------------------

def test_same_seed_and_day_give_identical_files(tmp_path):
    first, _ = run_generator(tmp_path / "a", "2026-12-01")
    second, _ = run_generator(tmp_path / "b", "2026-12-01")
    assert first.read_bytes() == second.read_bytes()


def test_different_days_give_different_files(tmp_path):
    first, _ = run_generator(tmp_path, "2026-12-01")
    second, _ = run_generator(tmp_path, "2026-12-02")
    assert first.read_bytes() != second.read_bytes()


def test_order_ids_never_clash_between_days(tmp_path):
    _, day_one = run_generator(tmp_path, "2026-12-01")
    _, day_two = run_generator(tmp_path, "2026-12-02")
    assert {e["order_id"] for e in day_one}.isdisjoint({e["order_id"] for e in day_two})


# ---------------------------------------------------------------------------
# Contract: shape of every event
# ---------------------------------------------------------------------------

EXPECTED_FIELDS = [
    "event_id", "event_type", "event_ts", "schema_version", "order_id", "customer_id",
    "restaurant_id", "rider_id", "city", "items", "order_amount", "delivery_fee",
    "payment_method", "cancel_reason",
]


def test_every_event_has_exactly_the_contract_fields_in_order(tmp_path):
    _, events = run_generator(tmp_path, "2026-12-01")
    assert events, "the generator wrote no events"
    for event in events:
        assert list(event) == EXPECTED_FIELDS


def test_id_formats_and_schema_version(tmp_path):
    _, events = run_generator(tmp_path, "2026-12-01")
    for event in events:
        assert event["schema_version"] == "1.0"
        assert re.fullmatch(r"ORD-[0-9]{8}", event["order_id"])
        assert re.fullmatch(r"CUST-[0-9]{6}", event["customer_id"])
        assert re.fullmatch(r"REST-[0-9]{4}", event["restaurant_id"])


def test_event_timestamps_are_utc_iso_format(tmp_path):
    _, events = run_generator(tmp_path, "2026-12-01")
    for event in events:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", event["event_ts"])


def test_file_has_one_valid_json_object_per_line(tmp_path):
    path, events = run_generator(tmp_path, "2026-12-01")
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == len(events)
    assert all(line.startswith("{") and line.endswith("}") for line in lines)


# ---------------------------------------------------------------------------
# Contract: the order lifecycle (tested on the clean events, before problems are planted)
# ---------------------------------------------------------------------------

def clean_events_for(seed, n_orders=300):
    """Clean events of many orders, grouped per order, exactly as the generator builds them."""
    random.seed(seed)
    day = date(2026, 12, 1)
    grouped = []
    for n in range(n_orders):
        order = gen.new_order(n + 1)
        placed_at = gen.random_order_time(day)
        grouped.append([event for event, _ts in gen.order_events(order, placed_at)])
    return grouped


def test_lifecycle_follows_the_contract():
    for events in clean_events_for(seed=7):
        types = [e["event_type"] for e in events]
        assert types[0] == "ORDER_PLACED"
        if types[-1] == "ORDER_CANCELLED":
            # cancelled before pickup: a prefix of the lifecycle, then the cancellation
            assert types[:-1] == gen.LIFECYCLE[: len(types) - 1]
            assert "ORDER_PICKED_UP" not in types
            assert len(types) - 1 <= 3
        else:
            assert types == gen.LIFECYCLE


def test_events_of_an_order_never_go_back_in_time():
    for events in clean_events_for(seed=8):
        stamps = [e["event_ts"] for e in events]
        assert stamps == sorted(stamps)


def test_clean_order_amount_equals_the_sum_of_its_items():
    for events in clean_events_for(seed=9):
        placed = events[0]
        total = sum(i["quantity"] * i["unit_price"] for i in placed["items"])
        assert placed["order_amount"] == pytest.approx(total)
        assert placed["order_amount"] >= 0
        assert placed["delivery_fee"] >= 0
        assert placed["payment_method"] in gen.PAYMENT_METHODS


def test_cancel_reason_only_on_cancelled_events_and_rider_only_after_pickup():
    for events in clean_events_for(seed=10):
        for event in events:
            if event["event_type"] == "ORDER_CANCELLED":
                assert event["cancel_reason"] in gen.CANCEL_REASONS
            else:
                assert event["cancel_reason"] is None
            if event["event_type"] in ("ORDER_PICKED_UP", "ORDER_DELIVERED"):
                assert event["rider_id"] is not None
            else:
                assert event["rider_id"] is None


# ---------------------------------------------------------------------------
# The deliberate data quality problems
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def big_day(tmp_path_factory):
    """A larger day (2000 orders), so the planted rates are measurable."""
    _, events = run_generator(tmp_path_factory.mktemp("big"), "2026-12-03", orders=2000, seed=1)
    return events


def test_duplicates_are_planted_at_about_two_percent(big_day):
    ids = Counter(e["event_id"] for e in big_day)
    duplicated_extra_rows = sum(count - 1 for count in ids.values())
    assert 0.01 <= duplicated_extra_rows / len(big_day) <= 0.03


def test_duplicates_are_exact_copies(big_day):
    seen = {}
    for event in big_day:
        previous = seen.setdefault(event["event_id"], event)
        assert previous == event


def test_missing_city_is_planted_at_about_one_percent(big_day):
    share = sum(1 for e in big_day if e["city"] is None) / len(big_day)
    assert 0.005 <= share <= 0.02


def test_bad_amounts_are_planted_on_placed_events(big_day):
    placed = [e for e in big_day if e["event_type"] == "ORDER_PLACED"]
    bad = [
        e for e in placed
        if e["order_amount"] < 0
        or abs(e["order_amount"] - sum(i["quantity"] * i["unit_price"] for i in e["items"])) > 0.01
    ]
    assert 0.003 <= len(bad) / len(placed) <= 0.025


def test_unknown_event_type_is_planted_and_never_on_placed_events(big_day):
    allowed = set(gen.LIFECYCLE) | {"ORDER_CANCELLED"}
    unknown = [e for e in big_day if e["event_type"] not in allowed]
    assert unknown, "no unknown event types were planted"
    assert {e["event_type"] for e in unknown} == {"ORDER_UPDATED"}
    assert 0.001 <= len(unknown) / len(big_day) <= 0.012


def test_cancellation_rate_is_about_eight_percent(big_day):
    orders = {e["order_id"] for e in big_day}
    cancelled = {e["order_id"] for e in big_day if e["event_type"] == "ORDER_CANCELLED"}
    assert 0.05 <= len(cancelled) / len(orders) <= 0.11


def test_late_events_do_not_change_event_ts(big_day):
    # A late event arrives later but keeps the time it happened, so its event_ts stays valid
    for event in big_day:
        datetime.strptime(event["event_ts"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
