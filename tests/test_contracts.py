import json
from datetime import UTC, datetime

from rtlocal import contracts
from rtlocal.contracts import BlueskyContract, OrdersContract

ALPHABET = set("234567abcdefghijklmnopqrstuvwxyz")


def test_tid_shape():
    t = contracts.tid(1_700_000_000_000_000)
    assert len(t) == 13
    assert set(t) <= ALPHABET


def test_tid_increasing():
    base = 1_700_000_000_000_000
    ids = [contracts.tid(base + i * 1000) for i in range(50)]
    assert ids == sorted(ids)
    assert len(set(ids)) == 50


def test_tid_2026_starts_with_3():
    micros = int(datetime(2026, 6, 1, tzinfo=UTC).timestamp() * 1_000_000)
    assert contracts.tid(micros).startswith("3")


def test_orders_marker():
    m = OrdersContract().marker(1000001, 1700000000000)
    assert json.loads(m.value) == {
        "event_id": "pilot-1000001",
        "order_id": 1000001,
        "source_version": 1,
        "op": "UPSERT",
        "status": "open",
        "amount_cents": 0,
        "produced_at_ms": 1700000000000,
    }
    assert m.key == b"1000001"
    assert m.token == "1000001"


def test_bluesky_marker():
    m = BlueskyContract().marker(42, 1798657609945)
    body = json.loads(m.value)
    assert body["$type"] == "message"
    p = body["payload"]
    assert p["did"] == "did:web:probe.invalid"
    assert p["collection"] == "invalid.probe.marker"
    assert p["operation"] == "create"
    assert p["rkey"] == "probe-42"
    assert len(p["rev"]) == 13
    assert p["time"].endswith("Z")
    assert m.key == b"at://did:web:probe.invalid/invalid.probe.marker/probe-42"
    assert m.token == "probe-42"


def _check_lookup(contract, tokens, default_view):
    oldest = 1798657609945
    sql = contract.lookup_sql(tokens, oldest)
    for stage in ("'raw'", "'changes'", "'view'"):
        assert stage in sql
    for token in tokens:
        assert token in sql
    assert default_view in sql
    assert "my_view" in contract.lookup_sql(tokens, oldest, view="my_view")
    expected = datetime.fromtimestamp(oldest / 1000 - 30, tz=UTC).strftime("%Y-%m-%d %H:%M:%S")
    assert f"TIMESTAMP '{expected}'" in sql


def test_orders_lookup_sql():
    _check_lookup(OrdersContract(), ["1000001", "1000002"], "ps_live_orders")


def test_bluesky_lookup_sql():
    _check_lookup(BlueskyContract(), ["probe-1", "probe-2"], "ps_bsky_records_by_cdc")


def test_in_list_escapes_quotes():
    assert contracts._in_list(["a", "it's"]) == "'a', 'it''s'"
