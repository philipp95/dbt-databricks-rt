"""The two event contracts of the pilot, as the probe and the fixture publisher need them.

A contract names the topic, builds a synthetic marker message and knows where that marker
becomes visible: in Bronze, in the accepted changes and in the dbt view a consumer reads.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime

_TID_ALPHABET = "234567abcdefghijklmnopqrstuvwxyz"


def tid(micros: int, clock_id: int = 0) -> str:
    """AT Protocol timestamp identifier: 13 sortable characters for a microsecond timestamp."""
    value = ((micros & ((1 << 53) - 1)) << 10) | (clock_id & 0x3FF)
    return "".join(_TID_ALPHABET[(value >> shift) & 31] for shift in range(60, -1, -5))


def _in_list(values: list[str]) -> str:
    return ", ".join("'" + value.replace("'", "''") + "'" for value in values)


def _since(oldest_ms: int) -> str:
    """Timestamp literal a little before the oldest pending marker, to let file skipping work."""
    moment = datetime.fromtimestamp(oldest_ms / 1000 - 30, tz=UTC)
    return "TIMESTAMP '" + moment.strftime("%Y-%m-%d %H:%M:%S") + "'"


@dataclass(frozen=True)
class Marker:
    marker_id: int
    token: str  # the value the lookup queries return for this marker
    key: bytes
    value: bytes


class OrdersContract:
    name = "orders"
    topic = "orders-pilot"
    key_field = "order_id"
    view = "ps_live_orders"
    baseline_view = "ps_orders_by_query"

    def marker(self, marker_id: int, now_ms: int) -> Marker:
        # Same shape as local/make_marker.py: an open, zero-value order in a reserved id range.
        body = {
            "event_id": f"pilot-{marker_id}",
            "order_id": marker_id,
            "source_version": 1,
            "op": "UPSERT",
            "status": "open",
            "amount_cents": 0,
            "produced_at_ms": now_ms,
        }
        return Marker(marker_id, str(marker_id), str(marker_id).encode(), json.dumps(body).encode())

    def lookup_sql(self, tokens: list[str], oldest_ms: int, view: str | None = None) -> str:
        ids = ", ".join(tokens)
        since = _since(oldest_ms)
        return (
            f"SELECT 'raw' AS stage, cast(message_key AS STRING) AS token FROM ps_broker_raw "
            f"WHERE kafka_timestamp >= {since} AND cast(message_key AS STRING) IN ({_in_list(tokens)}) "
            f"UNION ALL SELECT 'changes', cast(order_id AS STRING) FROM ps_order_changes "
            f"WHERE kafka_timestamp >= {since} AND order_id IN ({ids}) "
            f"UNION ALL SELECT 'view', cast(order_id AS STRING) FROM {view or self.view} "
            f"WHERE order_id IN ({ids}) AND source_version = 1"
        )


class BlueskyContract:
    name = "bluesky"
    topic = "bsky-commits"
    view = "ps_bsky_records_by_cdc"
    baseline_view = "ps_bsky_records_by_query"
    # A reserved author and collection that cannot collide with real records.
    probe_did = "did:web:probe.invalid"
    probe_collection = "invalid.probe.marker"

    @staticmethod
    def message_key(did: str, collection: str, rkey: str) -> bytes:
        return f"at://{did}/{collection}/{rkey}".encode()

    def marker(self, marker_id: int, now_ms: int) -> Marker:
        rkey = f"probe-{marker_id}"
        moment = datetime.fromtimestamp(now_ms / 1000, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"
        payload = {
            "$type": "network.bsky.jetstream.subscribeEvents#commit",
            "did": self.probe_did,
            "seq": marker_id,
            "time": moment,
            "operation": "create",
            "collection": self.probe_collection,
            "rkey": rkey,
            "rev": tid(now_ms * 1000),
            "cid": "probe",
            "record": {"$type": self.probe_collection, "createdAt": moment, "producedAtMs": now_ms},
        }
        body = {"$type": "message", "payload": payload}
        key = self.message_key(self.probe_did, self.probe_collection, rkey)
        return Marker(marker_id, rkey, key, json.dumps(body).encode())

    def lookup_sql(self, tokens: list[str], oldest_ms: int, view: str | None = None) -> str:
        keys = [self.message_key(self.probe_did, self.probe_collection, token).decode() for token in tokens]
        prefix = len(f"at://{self.probe_did}/{self.probe_collection}/") + 1
        mine = f"did = '{self.probe_did}' AND collection = '{self.probe_collection}'"
        since = _since(oldest_ms)
        return (
            f"SELECT 'raw' AS stage, substring(cast(message_key AS STRING), {prefix}) AS token "
            f"FROM ps_bsky_raw "
            f"WHERE kafka_timestamp >= {since} AND cast(message_key AS STRING) IN ({_in_list(keys)}) "
            f"UNION ALL SELECT 'changes', rkey FROM ps_bsky_changes "
            f"WHERE kafka_timestamp >= {since} AND {mine} AND rkey IN ({_in_list(tokens)}) "
            f"UNION ALL SELECT 'view', rkey FROM {view or self.view} "
            f"WHERE {mine} AND rkey IN ({_in_list(tokens)})"
        )


CONTRACTS = {"orders": OrdersContract(), "bluesky": BlueskyContract()}
