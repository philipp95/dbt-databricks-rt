"""Emit a synthetic JSON order. Use only a reserved ID range on an isolated topic."""

import json
import sys
import time

if len(sys.argv) != 2:
    sys.exit("Usage: python local/make_marker.py UNIQUE_NUMERIC_ID")
key = int(sys.argv[1])
if not 1000000 <= key < 2**63:
    sys.exit("Reserve a new positive BIGINT ID >= 1000000 per marker.")
print(
    json.dumps(
        dict(
            event_id=f"pilot-{key}",
            order_id=key,
            source_version=1,
            op="UPSERT",
            status="open",
            amount_cents=0,
            produced_at_ms=time.time_ns() // 1_000_000,
        )
    ),
    flush=True,
)
