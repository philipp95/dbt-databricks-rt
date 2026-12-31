import json

import pytest
from rtlocal import report


def marker(produced, visible, raw=None, changes=None):
    return {"produced_ms": produced, "raw_ms": raw, "changes_ms": changes, "visible_ms": visible}


def test_percentile_nearest_rank():
    data = [1, 2, 3, 4]
    assert report.percentile(data, 50) == 2
    assert report.percentile(data, 95) == 4
    assert report.percentile(data, 100) == 4
    assert report.percentile([7], 50) == 7


def test_marker_summary():
    s = report.marker_summary([marker(0, 10_000), marker(0, 20_000), marker(0, None)])
    assert s["markers"] == 3
    assert s["missing"] == 1
    assert s["late_or_missing"] == 1
    assert s["p50_s"] == 20.0
    assert s["max_s"] is None


def test_marker_summary_empty():
    assert report.marker_summary([]) == {"markers": 0}


def test_stage_summary():
    s = report.stage_summary([marker(1000, 10_000, raw=3000, changes=6000)])
    assert s["publish_to_bronze"]["p50"] == 2.0
    assert s["bronze_to_changes"]["p50"] == 3.0
    assert s["changes_to_view"]["p50"] == 4.0


def test_phase_summary():
    timeline = [
        {"at_ms": 0, "phase": "start"},
        {"at_ms": 1000, "phase": "warm"},
        {"at_ms": 61_000, "phase": "burst"},
        {"at_ms": 121_000, "phase": "verify"},
        {"at_ms": 131_000, "phase": "done"},
    ]
    markers = [marker(2000, 7000), marker(70_000, 90_000), marker(125_000, 126_000)]
    phases = report.phase_summary(markers, timeline)
    assert [p["phase"] for p in phases] == ["warm", "burst"]
    assert phases[0]["markers"] == 1
    assert phases[0]["p50_s"] == 5.0
    assert phases[0]["minutes"] == 1.0
    assert phases[1]["markers"] == 1
    assert phases[1]["p50_s"] == 20.0


def stat(received, acked, ops, final=False, rate=10):
    return {
        "received": received,
        "acknowledged": acked,
        "failed": 0,
        "connects": 1,
        "operations": {"create": ops},
        "events_per_s": rate,
        "final": final,
    }


def test_feed_summary_across_restart():
    stats = [stat(100, 100, 100), stat(250, 250, 250), stat(40, 40, 40), stat(90, 90, 90)]
    s = report.feed_summary(stats)
    assert s["events"] == 340
    assert s["acknowledged"] == 340
    assert s["failed"] == 0
    assert s["connections"] == 2
    assert s["operations"] == {"create": 340}
    assert report.feed_summary([]) == {}


def test_flow_summary():
    events = [
        {
            "event": "flow_progress",
            "flow": "f",
            "num_input_rows": 10,
            "duration_ms": {"triggerExecution": 100},
            "sources": [{"metrics": {"maxOffsetsBehindLatest": "5"}}],
        },
        {
            "event": "flow_progress",
            "flow": "f",
            "num_input_rows": 20,
            "duration_ms": {"triggerExecution": 300},
        },
        {"event": "flow_progress", "flow": "f", "num_input_rows": 0, "duration_ms": {}},
        {"event": "other"},
    ]
    s = report.flow_summary(events)["f"]
    assert s["batches"] == 2
    assert s["rows"] == 30
    assert s["p50_ms"] == 100
    assert s["max_ms"] == 300
    assert s["largest_batch_rows"] == 20


def test_traffic_summary_separates_markers_touched_by_a_disturbance():
    timeline = [
        {"at_ms": 0, "phase": "start"},
        {"at_ms": 1000, "phase": "steady"},
        {"at_ms": 61_000, "phase": "pipeline_paused"},
        {"at_ms": 91_000, "phase": "steady_after_restart"},
        {"at_ms": 151_000, "phase": "drain"},
    ]
    markers = [
        marker(2000, 12_000),  # steady and visible in time
        marker(55_000, 100_000),  # published in steady, caught by the pause
        marker(70_000, 105_000),  # published during the pause
        marker(100_000, 110_000),  # steady again
        marker(140_000, None),  # never seen
    ]
    traffic = report.traffic_summary(markers, timeline)
    assert traffic["undisturbed"]["markers"] == 2
    assert traffic["undisturbed"]["max_s"] == 10.0
    assert traffic["disturbed"]["markers"] == 3
    assert traffic["disturbed"]["missing"] == 1


def test_feed_summary_counts_a_restart_that_begins_with_a_burst():
    # The second bridge process receives more in its first ten seconds than the first one in total.
    stats = [
        stat(100, 100, 100),
        stat(120, 120, 120, final=True),
        stat(500, 500, 500),
        stat(520, 520, 520, final=True),
    ]
    summary = report.feed_summary(stats)
    assert summary["events"] == 120 + 520
    assert summary["operations"] == {"create": 640}


def test_merge_summary():
    events = [
        {"event": "auto_cdc_merge", "flow": "f", "merge_ms": ms, "metrics": {"rows": 1}}
        for ms in (10, 20, 30, 40)
    ]
    s = report.merge_summary(events)["f"]
    assert s["batches"] == 4
    assert s["p50_ms"] == 20
    assert s["max_ms"] == 40
    assert s["first_quarter_p50_ms"] == 10
    assert s["last_quarter_p50_ms"] == 40
    assert s["rows"] == 4


def test_write(tmp_path):
    def jsonl(name, records):
        (tmp_path / name).write_text("\n".join(json.dumps(r) for r in records) + "\n")

    jsonl(
        "timeline.jsonl",
        [
            {"at_ms": 1_000_000, "phase": "start"},
            {"at_ms": 1_001_000, "phase": "warm"},
            {"at_ms": 1_061_000, "phase": "done"},
        ],
    )
    (tmp_path / "probe-bluesky.csv").write_text(
        "marker_id,produced_ms,raw_ms,changes_ms,visible_ms,polls,last_query_ms\n"
        "1,1002000,1003000,1004000,1007000,3,100\n"
        "2,1003000,1004000,1005000,1010000,4,100\n"
    )
    jsonl(
        "event_log.jsonl",
        [
            {
                "event": "flow_progress",
                "flow": "f",
                "num_input_rows": 5,
                "duration_ms": {"triggerExecution": 50},
                "logged_at_ms": 1_002_000,
            }
        ],
    )
    jsonl(
        "health.jsonl",
        [{"cpu_busy": 0.5, "load1": 1.0, "temperature_c": 50, "logged_at_ms": 1_002_000}],
    )
    jsonl("bridge_stats.jsonl", [stat(10, 10, 10)])
    out = report.write(tmp_path)
    assert (tmp_path / "summary.json").exists()
    assert (tmp_path / "report.md").exists()
    assert out == str(tmp_path / "report.md")
    assert "## Marker latency" in (tmp_path / "report.md").read_text()
    assert json.loads((tmp_path / "summary.json").read_text())["latency"]["markers"] == 2


@pytest.mark.parametrize("values", [[5]])
def test_spread_single(values):
    assert report.spread(values)["max"] == 5
