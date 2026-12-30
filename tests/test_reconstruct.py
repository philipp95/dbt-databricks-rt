from rtlocal import reconstruct

CHAIN = ("bronze", "changes", "state")


def batch(flow, start_s, duration_ms, rows=10, commit_offsets_ms=0):
    """One event-log line for a micro-batch that started `start_s` seconds after 19:00 UTC."""
    minutes, seconds = divmod(start_s, 60)
    return {
        "event": "flow_progress",
        "flow": flow,
        "num_input_rows": rows,
        "batch_started_at": f"2026-12-30T19:{minutes:02d}:{seconds:02d}.000Z",
        "duration_ms": {"triggerExecution": duration_ms, "commitOffsets": commit_offsets_ms},
    }


BASE = reconstruct._millis("2026-12-30T19:00:00.000Z")


def at(seconds):
    return BASE + int(seconds * 1000)


def test_flow_batches_skip_empty_batches_and_subtract_the_offset_commit():
    events = [
        batch("bronze", 4, 500, commit_offsets_ms=40),
        batch("bronze", 8, 300, rows=0),
        batch("changes", 4, 100),
        {"event": "auto_cdc_merge", "flow": "bronze"},
    ]
    assert reconstruct.flow_batches(events, "bronze") == [(at(4), at(4.46))]


def test_a_marker_moves_down_the_chain_one_batch_after_the_other():
    events = [
        batch("bronze", 4, 500),
        batch("changes", 4, 500),  # starts before Bronze has committed: too early
        batch("changes", 8, 600),
        batch("state", 8, 2000),  # starts before the changes are committed: too early
        batch("state", 12, 2500),
    ]
    marker = {"marker_id": 1, "produced_ms": at(1)}
    assert reconstruct.stage_commits([marker], events, CHAIN) == [[at(4.5), at(8.6), at(14.5)]]


def test_a_marker_published_exactly_at_a_batch_start_is_in_that_batch():
    events = [batch("bronze", 4, 500), batch("changes", 8, 500), batch("state", 12, 500)]
    assert reconstruct.stage_commits([{"produced_ms": at(4)}], events, CHAIN)[0][0] == at(4.5)


def test_unknown_from_the_stage_where_no_later_batch_exists():
    events = [batch("bronze", 4, 500), batch("changes", 8, 500)]
    assert reconstruct.stage_commits([{"produced_ms": at(1)}], events, CHAIN) == [[at(4.5), at(8.5), None]]
    assert reconstruct.stage_commits([{"produced_ms": at(99)}], events, CHAIN) == [[None, None, None]]


def test_committed_markers_use_the_probe_format():
    events = [batch("bronze", 4, 500), batch("changes", 8, 500), batch("state", 12, 500)]
    rebuilt = reconstruct.committed_markers([{"marker_id": 7, "produced_ms": at(1)}], events, CHAIN)
    assert rebuilt == [
        {
            "marker_id": 7,
            "produced_ms": at(1),
            "raw_ms": at(4.5),
            "changes_ms": at(8.5),
            "visible_ms": at(12.5),
        }
    ]


def test_agreement_reports_how_far_the_probe_lags_the_commit():
    seen = [{"visible_ms": 11_000}, {"visible_ms": 22_500}, {"visible_ms": None}]
    computed = [{"visible_ms": 10_000}, {"visible_ms": 22_000}, {"visible_ms": 30_000}]
    result = reconstruct.agreement(seen, computed)
    assert result["compared"] == 2
    assert result["p05_s"] == 0.5
    assert result["p95_s"] == 1.0
    assert reconstruct.agreement([{"visible_ms": None}], [{"visible_ms": 1}]) == {"compared": 0}
