"""Work out from the event log when each marker was committed at every pipeline stage.

The probe measures what a consumer sees. This is the second, independent view the proposal asks
for: it follows a marker through the micro-batches of the flow chain and needs no query at all.
A marker published at time t lands in the first Bronze batch that starts at or after t. It is
committed when that batch ends. The next flow picks it up in its first batch that starts at or
after that commit, and so on down the chain.
"""

from __future__ import annotations

import bisect
from datetime import datetime

# The flows a Bluesky marker passes, in order: Bronze, accepted changes, current state.
BLUESKY_CHAIN = ("ps_bsky_raw", "ps_bsky_changes", "ps_bsky_apply_changes")


def _millis(timestamp: str) -> int:
    return int(datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp() * 1000)


def flow_batches(events: list[dict], flow: str) -> list[tuple[int, int]]:
    """(start, commit) in epoch milliseconds for every micro-batch of a flow that had input."""
    batches = []
    for event in events:
        if event.get("event") != "flow_progress" or event.get("flow") != flow:
            continue
        if not event.get("num_input_rows"):
            continue
        start = _millis(event["batch_started_at"])
        duration = event.get("duration_ms") or {}
        # The sink commits before the offsets are marked as done.
        commit = start + duration.get("triggerExecution", 0) - duration.get("commitOffsets", 0)
        batches.append((start, commit))
    batches.sort()
    return batches


def stage_commits(markers: list[dict], events: list[dict], chain: tuple[str, ...]) -> list[list[int | None]]:
    """For every marker the commit time at each flow of the chain, or None from where it is unknown."""
    per_flow = [flow_batches(events, flow) for flow in chain]
    starts = [[start for start, _ in batches] for batches in per_flow]
    result = []
    for marker in markers:
        moment: int | None = marker["produced_ms"]
        commits: list[int | None] = []
        for batches, batch_starts in zip(per_flow, starts, strict=True):
            if moment is not None:
                index = bisect.bisect_left(batch_starts, moment)
                moment = batches[index][1] if index < len(batches) else None
            commits.append(moment)
        result.append(commits)
    return result


def committed_markers(markers: list[dict], events: list[dict], chain: tuple[str, ...]) -> list[dict]:
    """Markers in the probe's format, with stage times taken from the event log instead of queries."""
    rebuilt = []
    for marker, (raw, changes, view) in zip(markers, stage_commits(markers, events, chain), strict=True):
        rebuilt.append(
            {
                "marker_id": marker.get("marker_id"),
                "produced_ms": marker["produced_ms"],
                "raw_ms": raw,
                "changes_ms": changes,
                "visible_ms": view,
            }
        )
    return rebuilt


def agreement(markers: list[dict], rebuilt: list[dict]) -> dict:
    """How far the probe's observation lies behind the reconstructed commit, in seconds."""
    gaps = sorted(
        (seen["visible_ms"] - computed["visible_ms"]) / 1000
        for seen, computed in zip(markers, rebuilt, strict=True)
        if seen.get("visible_ms") and computed.get("visible_ms")
    )
    if not gaps:
        return {"compared": 0}
    pick = lambda share: gaps[min(len(gaps) - 1, int(share * len(gaps)))]  # noqa: E731
    return {
        "compared": len(gaps),
        "median_s": round(pick(0.5), 2),
        "p05_s": round(pick(0.05), 2),
        "p95_s": round(pick(0.95), 2),
    }
