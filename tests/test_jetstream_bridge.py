from datetime import UTC, datetime

from rtlocal import jetstream_bridge as jb


def test_event_micros():
    expected = int(datetime(2026, 12, 30, 18, 50, 54, 941960, tzinfo=UTC).timestamp()) * 1_000_000 + 941960
    assert expected == 1798656654941960
    assert jb.event_micros({"time": "2026-12-30T18:50:54.941960Z"}) == 1798656654941960


def test_event_micros_exact_for_many_fractions():
    for micro in (1, 999999, 123457, 941960, 500000):
        got = jb.event_micros({"time": f"2026-12-30T18:50:54.{micro:06d}Z"})
        assert got == 1798656654 * 1_000_000 + micro


def test_event_micros_missing_or_malformed():
    assert jb.event_micros({}) is None
    assert jb.event_micros({"time": "nonsense"}) is None
    assert jb.event_micros({"time": None}) is None


def test_subscribe_url():
    cols = ("app.bsky.feed.*", "app.bsky.graph.*")
    url = jb.subscribe_url("host", cols, None)
    assert url.startswith("wss://host/xrpc/network.bsky.jetstream.subscribeEvents?")
    assert "kinds=commit" in url
    assert url.count("collections=") == 2
    assert "cursor" not in url
    assert jb.subscribe_url("host", cols, 7).endswith("cursor=7")


def test_resume_cursor():
    assert jb.resume_cursor("a", None, 5) is None
    assert jb.resume_cursor("a", {"host": "a", "seq": 11, "time_us": 100}, 5) == 11
    assert jb.resume_cursor("b", {"host": "a", "seq": 11, "time_us": 100}, 5) == 95
    assert jb.resume_cursor("a", {"host": "a", "seq": None, "time_us": 100}, 5) == 95


def test_message_key():
    assert jb.message_key({"did": "d", "collection": "c", "rkey": "r"}) == b"at://d/c/r"
    assert jb.message_key({"did": "d", "collection": "c"}) is None
