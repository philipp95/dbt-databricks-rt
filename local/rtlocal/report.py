"""Summarise one test run: marker latency, pipeline batches, feed volume and machine load.

Reads the files a run leaves in its results folder and writes summary.json and report.md there.
Percentiles are nearest-rank, as in local/score.py. A missing marker counts as an infinite delay.
"""

from __future__ import annotations

import csv
import json
import math
import re
import time
from pathlib import Path

from . import paths, reconstruct

LIMIT_MS = 60_000
STAGES = (
    ("publish_to_bronze", "produced_ms", "raw_ms"),
    ("bronze_to_changes", "raw_ms", "changes_ms"),
    ("changes_to_view", "changes_ms", "visible_ms"),
)


def latest_run() -> Path:
    runs = sorted(path for path in paths.RESULTS.glob("run-*") if path.is_dir())
    if not runs:
        raise SystemExit(f"No test run found in {paths.RESULTS}")
    return runs[-1]


def load_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            records.append(json.loads(line))
        except ValueError:
            continue
    return records


def load_markers(path: Path) -> list[dict]:
    if not path.exists():
        return []
    markers = []
    with open(path, newline="", encoding="utf-8") as source:
        for row in csv.DictReader(source):
            markers.append({key: (int(value) if value else None) for key, value in row.items()})
    return markers


def percentile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(share * len(ordered) / 100) - 1)]


def spread(values: list[float], shares=(50, 95, 99, 100)) -> dict:
    if not values:
        return {}
    return {("max" if share == 100 else f"p{share}"): percentile(values, share) for share in shares}


def marker_summary(markers: list[dict]) -> dict:
    delays = [(m["visible_ms"] - m["produced_ms"]) if m["visible_ms"] else math.inf for m in markers]
    if not delays:
        return {"markers": 0}
    late = sum(delay >= LIMIT_MS for delay in delays)
    summary = {
        "markers": len(delays),
        "missing": sum(math.isinf(delay) for delay in delays),
        "late_or_missing": late,
        "within_60s": round((len(delays) - late) / len(delays), 4),
    }
    for name, value in spread(delays).items():
        summary[f"{name}_s"] = None if math.isinf(value) else round(value / 1000, 2)
    return summary


def stage_summary(markers: list[dict]) -> dict:
    stages = {}
    for name, start, end in STAGES:
        values = [m[end] - m[start] for m in markers if m.get(start) and m.get(end)]
        stages[name] = {key: round(value / 1000, 2) for key, value in spread(values, (50, 95, 100)).items()}
    return stages


def phase_summary(markers: list[dict], timeline: list[dict]) -> list[dict]:
    marks = [mark for mark in timeline if mark["phase"] not in ("start",)]
    phases = []
    for mark, following in zip(marks, marks[1:] + [None], strict=True):
        if mark["phase"] in ("verify", "done", "failed"):
            continue
        end = following["at_ms"] if following else math.inf
        inside = [m for m in markers if mark["at_ms"] <= m["produced_ms"] < end]
        phases.append(
            {
                "phase": mark["phase"],
                "started": _clock(mark["at_ms"]),
                "minutes": None if following is None else round((end - mark["at_ms"]) / 60000, 1),
                **marker_summary(inside),
            }
        )
    return phases


def traffic_summary(markers: list[dict], timeline: list[dict]) -> dict:
    """Split the markers into undisturbed traffic and everything a disturbance touched.

    A marker is undisturbed when it was published in a phase whose name starts with "steady" and
    became visible before that phase ended. The proposal asks to test restarts separately.
    """
    marks = [mark for mark in timeline if mark["phase"] != "start"]
    undisturbed, disturbed = [], []
    for marker in markers:
        calm = False
        for mark, following in zip(marks, marks[1:] + [None], strict=True):
            end = following["at_ms"] if following else math.inf
            if mark["at_ms"] <= marker["produced_ms"] < end:
                calm = (
                    mark["phase"].startswith("steady")
                    and bool(marker["visible_ms"])
                    and marker["visible_ms"] < end
                )
        (undisturbed if calm else disturbed).append(marker)
    return {"undisturbed": marker_summary(undisturbed), "disturbed": marker_summary(disturbed)}


def flow_summary(events: list[dict]) -> dict:
    flows: dict[str, dict] = {}
    for event in events:
        if event.get("event") != "flow_progress" or not event.get("num_input_rows"):
            continue
        flow = flows.setdefault(event["flow"], {"durations": [], "rows": 0, "largest": 0})
        flow["durations"].append(event["duration_ms"].get("triggerExecution", 0))
        flow["rows"] += event["num_input_rows"]
        flow["largest"] = max(flow["largest"], event["num_input_rows"])
    summary = {}
    for name, flow in flows.items():
        summary[name] = {
            "batches": len(flow["durations"]),
            "rows": flow["rows"],
            "largest_batch_rows": flow["largest"],
            **{f"{key}_ms": value for key, value in spread(flow["durations"], (50, 95, 100)).items()},
        }
    return summary


def merge_summary(events: list[dict]) -> dict:
    merges = [event for event in events if event.get("event") == "auto_cdc_merge"]
    by_flow: dict[str, list[dict]] = {}
    for merge in merges:
        by_flow.setdefault(merge["flow"], []).append(merge)
    summary = {}
    for flow, rows in by_flow.items():
        durations = [row["merge_ms"] for row in rows]
        quarter = max(1, len(rows) // 4)
        totals: dict[str, int] = {}
        for row in rows:
            for key, value in (row.get("metrics") or {}).items():
                totals[key] = totals.get(key, 0) + (value or 0)
        summary[flow] = {
            "batches": len(rows),
            **{f"{key}_ms": value for key, value in spread(durations, (50, 95, 100)).items()},
            "first_quarter_p50_ms": percentile(durations[:quarter], 50),
            "last_quarter_p50_ms": percentile(durations[-quarter:], 50),
            **totals,
        }
    return summary


def expectation_summary(events: list[dict]) -> dict:
    totals: dict[str, int] = {}
    for event in events:
        for table, counters in (event.get("expectations") or {}).items():
            for name, value in counters.items():
                totals[f"{table}.{name}"] = totals.get(f"{table}.{name}", 0) + value
    return totals


def feed_summary(stats: list[dict]) -> dict:
    if not stats:
        return {}
    received = acknowledged = failed = connects = 0
    operations: dict[str, int] = {}
    previous = None
    for record in stats:
        # Counters restart with every bridge process. A process ends with a record marked final.
        # A lower count also means a new process, in case the last one was killed.
        if previous is None or previous.get("final") or record["received"] < previous["received"]:
            base = {"received": 0, "acknowledged": 0, "failed": 0, "connects": 0, "operations": {}}
        else:
            base = previous
        received += record["received"] - base["received"]
        acknowledged += record["acknowledged"] - base["acknowledged"]
        failed += record["failed"] - base["failed"]
        connects += record["connects"] - base["connects"]
        for name, value in record["operations"].items():
            operations[name] = operations.get(name, 0) + value - base["operations"].get(name, 0)
        previous = record
    rates = [record["events_per_s"] for record in stats if not record.get("final")]
    live = [rate for rate in rates if rate > 0]
    return {
        "events": received,
        "acknowledged": acknowledged,
        "failed": failed,
        "connections": connects,
        "operations": operations,
        "median_events_per_s": percentile(live, 50) if live else 0,
        "peak_events_per_s": max(rates) if rates else 0,
    }


def machine_summary(health: list[dict]) -> dict:
    if not health:
        return {}
    busy = [record["cpu_busy"] for record in health]
    temperatures = [record["temperature_c"] for record in health if record.get("temperature_c") is not None]
    return {
        "samples": len(health),
        "cpu_busy_avg": round(sum(busy) / len(busy), 3),
        "cpu_busy_p95": percentile(busy, 95),
        "cpu_busy_max": max(busy),
        "load1_max": round(max(record["load1"] for record in health), 2),
        "temperature_avg_c": round(sum(temperatures) / len(temperatures), 1) if temperatures else None,
        "temperature_max_c": max(temperatures) if temperatures else None,
    }


def _clock(at_ms: float) -> str:
    return time.strftime("%H:%M:%S", time.gmtime(at_ms / 1000))


def summarise(run_dir: Path) -> dict:
    timeline = load_jsonl(run_dir / "timeline.jsonl")
    markers = load_markers(run_dir / "probe-bluesky.csv")
    events = load_jsonl(run_dir / "event_log.jsonl")
    started = timeline[0]["at_ms"] if timeline else None
    ended = timeline[-1]["at_ms"] if timeline else None
    events = [event for event in events if started is None or event["logged_at_ms"] >= started]
    health = [
        record
        for record in load_jsonl(run_dir / "health.jsonl")
        if started is None or record.get("logged_at_ms", started) >= started
    ]
    dbt_log = (
        (run_dir / "dbt_build.log").read_text(encoding="utf-8")
        if (run_dir / "dbt_build.log").exists()
        else ""
    )
    dbt_line = re.findall(r"PASS=\d+ WARN=\d+ ERROR=\d+ SKIP=\d+[^\n]*", dbt_log)
    counts_file = run_dir / "counts.json"
    committed = reconstruct.committed_markers(markers, events, reconstruct.BLUESKY_CHAIN)
    feed = [
        record
        for record in load_jsonl(run_dir / "bridge_stats.jsonl")
        if started is None or record.get("logged_at_ms", started) >= started
    ]
    return {
        "run": run_dir.name,
        "started_utc": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(started / 1000)) if started else None,
        "minutes": round((ended - started) / 60000, 1) if started else None,
        "outcome": timeline[-1]["phase"] if timeline else "unknown",
        "latency": marker_summary(markers),
        "stages": stage_summary(markers),
        "traffic": traffic_summary(markers, timeline),
        "phases": phase_summary(markers, timeline),
        "pipeline": {
            "latency": marker_summary(committed),
            "stages": stage_summary(committed),
            "traffic": traffic_summary(committed, timeline),
            "phases": phase_summary(committed, timeline),
            "probe_behind_commit": reconstruct.agreement(markers, committed),
        },
        "feed": feed_summary(feed),
        "flows": flow_summary(events),
        "auto_cdc": merge_summary(events),
        "expectations": expectation_summary(events),
        "machine": machine_summary(health),
        "counts": json.loads(counts_file.read_text()) if counts_file.exists() else {},
        "dbt": dbt_line[-1] if dbt_line else None,
        "timeline": [{key: value for key, value in mark.items() if key != "plan"} for mark in timeline],
    }


def _table(header: list[str], rows: list[list]) -> list[str]:
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    lines += ["| " + " | ".join("" if cell is None else str(cell) for cell in row) + " |" for row in rows]
    return lines + [""]


def _seconds(value) -> str:
    return "n/a" if value is None else f"{value} s"


def _latency_block(block: dict) -> list[str]:
    latency = block["latency"]
    lines = _table(
        ["markers", "missing", "60 s or more", "within 60 s", "p50", "p95", "p99", "max"],
        [
            [
                latency["markers"],
                latency["missing"],
                latency["late_or_missing"],
                f"{latency['within_60s']:.2%}",
                _seconds(latency.get("p50_s")),
                _seconds(latency.get("p95_s")),
                _seconds(latency.get("p99_s")),
                _seconds(latency.get("max_s")),
            ]
        ],
    )
    lines += [
        "Undisturbed: published in a steady phase and visible before that phase ended. "
        "Disturbed: every other marker, including those caught by an outage, a burst or a restart.",
        "",
    ]
    lines += _table(
        ["traffic", "markers", "missing", "60 s or more", "p50", "p95", "p99", "max"],
        [
            [
                name,
                t.get("markers"),
                t.get("missing"),
                t.get("late_or_missing"),
                _seconds(t.get("p50_s")),
                _seconds(t.get("p95_s")),
                _seconds(t.get("p99_s")),
                _seconds(t.get("max_s")),
            ]
            for name, t in block["traffic"].items()
            if t.get("markers")
        ],
    )
    lines += _table(
        ["stage", "p50", "p95", "max"],
        [
            [name, _seconds(s.get("p50")), _seconds(s.get("p95")), _seconds(s.get("max"))]
            for name, s in block["stages"].items()
            if s
        ],
    )
    lines += _table(
        ["phase", "started (UTC)", "minutes", "markers", "missing", "p50", "p95", "max"],
        [
            [
                p["phase"],
                p["started"],
                p["minutes"],
                p.get("markers"),
                p.get("missing"),
                _seconds(p.get("p50_s")) if p.get("markers") else "",
                _seconds(p.get("p95_s")) if p.get("markers") else "",
                _seconds(p.get("max_s")) if p.get("markers") else "",
            ]
            for p in block["phases"]
        ],
    )
    return lines


def render(summary: dict) -> str:
    latency, machine, feed = summary["latency"], summary["machine"], summary["feed"]
    lines = [
        f"# Local test run {summary['run']}",
        "",
        f"Started {summary['started_utc']} UTC, {summary['minutes']} minutes, outcome: {summary['outcome']}.",
        "",
    ]
    if latency.get("markers"):
        lines += [
            "## Marker latency seen by the consumer",
            "",
            "Time from publishing a marker to the first SQL response that shows it in the dbt view. "
            "A marker the probe never saw counts as missing, whatever the reason.",
            "",
        ]
        lines += _latency_block(summary)
        pipeline = summary["pipeline"]
        behind = pipeline["probe_behind_commit"]
        lines += [
            "## Marker latency inside the pipeline",
            "",
            "Time from publishing a marker to the commit of the current-state table, worked out from "
            "the micro-batch timings in the event log. It needs no query, so it also covers markers "
            "the probe could not observe. It leaves out the consumer's own query.",
            "",
        ]
        if behind.get("compared"):
            lines += [
                f"For the {behind['compared']} markers both methods cover, the probe saw the marker "
                f"{behind['median_s']} s after the computed commit at the median "
                f"({behind['p05_s']} s at the 5th percentile, {behind['p95_s']} s at the 95th).",
                "",
            ]
        lines += _latency_block(pipeline)
    if feed:
        lines += [
            "## Feed",
            "",
            f"{feed['events']:,} events received, {feed['failed']} not delivered to Kafka, "
            f"{feed['connections']} connections. Median {feed['median_events_per_s']} events/s, "
            f"peak {feed['peak_events_per_s']} events/s. Operations: {feed['operations']}.",
            "",
        ]
    if summary["flows"]:
        lines += ["## Pipeline flows", ""]
        lines += _table(
            ["flow", "batches with data", "rows", "largest batch", "p50", "p95", "max"],
            [
                [
                    name,
                    f["batches"],
                    f"{f['rows']:,}",
                    f"{f['largest_batch_rows']:,}",
                    f"{f.get('p50_ms')} ms",
                    f"{f.get('p95_ms')} ms",
                    f"{f.get('max_ms')} ms",
                ]
                for name, f in summary["flows"].items()
            ],
        )
    if summary["auto_cdc"]:
        lines += ["## AUTO CDC stand-in", ""]
        lines += _table(
            ["flow", "merges", "p50", "p95", "max", "p50 first quarter", "p50 last quarter"],
            [
                [
                    name,
                    m["batches"],
                    f"{m.get('p50_ms')} ms",
                    f"{m.get('p95_ms')} ms",
                    f"{m.get('max_ms')} ms",
                    f"{m['first_quarter_p50_ms']} ms",
                    f"{m['last_quarter_p50_ms']} ms",
                ]
                for name, m in summary["auto_cdc"].items()
            ],
        )
    if summary["expectations"]:
        lines += ["## Expectations", ""]
        lines += _table(
            ["counter", "records"], [[name, f"{value:,}"] for name, value in summary["expectations"].items()]
        )
    if summary["counts"]:
        lines += ["## Row counts at the end", ""]
        lines += _table(
            ["relation", "rows"], [[name, f"{value:,}"] for name, value in summary["counts"].items()]
        )
    if summary["dbt"]:
        lines += ["## dbt build", "", summary["dbt"], ""]
    if machine:
        lines += [
            "## Machine",
            "",
            f"CPU busy {machine['cpu_busy_avg']:.0%} on average, "
            f"{machine['cpu_busy_p95']:.0%} at p95, {machine['cpu_busy_max']:.0%} at most. "
            f"Highest temperature {machine['temperature_max_c']} C, highest load {machine['load1_max']}.",
            "",
        ]
    return "\n".join(lines)


def write(run_dir: Path) -> str:
    summary = summarise(run_dir)
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    report = run_dir / "report.md"
    report.write_text(render(summary), encoding="utf-8")
    return str(report)
