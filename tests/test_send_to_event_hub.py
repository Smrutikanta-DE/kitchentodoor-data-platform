"""
Tests for the helper functions in generator/send_to_event_hub.py.

They need no Azure account and no network: only the small pure functions are
tested (reading the .env file, choosing the partition key).

Run from the project root:
    python -m pytest
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "generator"))

import send_to_event_hub as sender  # noqa: E402


# ---------------------------------------------------------------------------
# partition_key_of: events of one order must share one key
# ---------------------------------------------------------------------------

def test_partition_key_is_the_order_id():
    line = json.dumps({"event_id": "e1", "order_id": "ORD-03360001"})
    assert sender.partition_key_of(line) == "ORD-03360001"


def test_same_order_gives_the_same_key_for_every_step():
    placed = json.dumps({"event_type": "ORDER_PLACED", "order_id": "ORD-03360002"})
    delivered = json.dumps({"event_type": "ORDER_DELIVERED", "order_id": "ORD-03360002"})
    assert sender.partition_key_of(placed) == sender.partition_key_of(delivered)


def test_unreadable_json_falls_back_to_unknown():
    assert sender.partition_key_of("this is not json") == "unknown"
    assert sender.partition_key_of("") == "unknown"


def test_missing_order_id_falls_back_to_unknown():
    assert sender.partition_key_of(json.dumps({"event_id": "e1"})) == "unknown"


def test_json_that_is_not_an_object_falls_back_to_unknown():
    assert sender.partition_key_of("[1, 2, 3]") == "unknown"
    assert sender.partition_key_of("42") == "unknown"


# ---------------------------------------------------------------------------
# load_env: reads KEY=value lines, value may contain "=" and ";"
# ---------------------------------------------------------------------------

def test_load_env_reads_a_value_that_contains_equals_and_semicolons(tmp_path, monkeypatch):
    monkeypatch.delenv("TEST_KEY", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text("TEST_KEY=Endpoint=sb://host/;SharedAccessKey=abc=;EntityPath=orders\n", encoding="utf-8")
    sender.load_env(str(env_file))
    assert sender.os.environ["TEST_KEY"] == "Endpoint=sb://host/;SharedAccessKey=abc=;EntityPath=orders"


def test_load_env_ignores_comments_and_blank_lines(tmp_path, monkeypatch):
    monkeypatch.delenv("TEST_KEY", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text("# a comment\n\n   \nTEST_KEY=value\nnot a setting line\n", encoding="utf-8")
    sender.load_env(str(env_file))
    assert sender.os.environ["TEST_KEY"] == "value"


def test_load_env_does_not_replace_a_value_that_is_already_set(tmp_path, monkeypatch):
    monkeypatch.setenv("TEST_KEY", "from the real environment")
    env_file = tmp_path / ".env"
    env_file.write_text("TEST_KEY=from the file\n", encoding="utf-8")
    sender.load_env(str(env_file))
    assert sender.os.environ["TEST_KEY"] == "from the real environment"


def test_load_env_with_no_file_does_nothing(tmp_path):
    sender.load_env(str(tmp_path / "does-not-exist.env"))   # must not raise
