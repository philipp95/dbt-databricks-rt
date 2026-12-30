"""Scripted tests for the local emulation.

`fixture_protocol` replays the order fixtures of the pilot and checks every expected state,
including a pause and resume of the pipeline. `timed_run` drives the Bluesky reference feed
through a steady phase, a producer outage, a replay burst and a pipeline restart while the
probe measures latency, then verifies the result with dbt and stops everything.
"""

from __future__ import annotations

import json
import shutil
import sys
import time
from pathlib import Path

from . import dbt_local, endpoint, paths, publish, services
from .contracts import CONTRACTS

ORDERS, BLUESKY = "orders_pipeline", "bluesky_pipeline"
FIXTURES = paths.ROOT / "fixtures"

# Expected rows of ps_live_orders after each fixture file, as in the pilot README.
EXPECTED_ORDERS = {
    "01_initial.jsonl": [(101, 10, "open", 4000, 0), (102, 10, "paid", 9000, 9000)],
    "02_changes.jsonl": [(101, 30, "paid", 4200, 4200), (103, 10, "paid", 1800, 1800)],
    "03_replay.jsonl": [
        (101, 30, "paid", 4200, 4200),
        (103, 10, "paid", 1800, 1800),
        (104, 10, "open", 700, 0),
    ],
}
LIVE_ORDERS = (
    "SELECT order_id, source_version, status, amount_cents, paid_cents FROM ps_live_orders ORDER BY order_id"
)


def log(message: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {message}", flush=True)


def wait_for(sql: str, expected, timeout: float = 120.0) -> tuple[bool, float, object]:
    """Poll a query until it returns the expected rows. Returns (matched, seconds, last rows)."""
    started = time.time()
    rows: object = None
    while time.time() - started < timeout:
        try:
            rows = [tuple(row) for row in endpoint.query(sql)]
        except Exception as error:
            rows = f"query failed: {str(error).splitlines()[0][:160]}"
        if rows == expected:
            return True, time.time() - started, rows
        time.sleep(1.0)
    return False, time.time() - started, rows


def expectation_totals() -> dict[str, int]:
    totals: dict[str, int] = {}
    if paths.EVENT_LOG.exists():
        for line in paths.EVENT_LOG.read_text(encoding="utf-8").splitlines():
            record = json.loads(line)
            for table, counters in (record.get("expectations") or {}).items():
                for name, value in counters.items():
                    totals[f"{table}.{name}"] = totals.get(f"{table}.{name}", 0) + value
    return totals


def bring_up(pipelines: list[str], max_hours: float) -> None:
    from . import cli

    specs = cli._specs()
    paths.ensure_dirs()
    cli.arm_watchdog(max_hours)
    services.start_kafka()
    services.ensure_topics(sorted({specs[key].configuration["ps_topic"] for key in pipelines}))
    services.start_endpoint()
    services.start_pipeline(pipelines)
    endpoint.register_tables()
    result = dbt_local.run(["run", *dbt_local.select_args(pipelines)], capture=True)
    if result.returncode:
        print(result.stdout)
        raise RuntimeError("dbt run failed")


def fixture_protocol(keep_up: bool = False) -> int:
    """The fixture protocol of the pilot, on a fresh local topic and schema."""
    if any(services.is_running(name) for name in services.ALL):
        log("Services are running. Stop them with `local/rt down` and run `local/rt clean` first.")
        return 2
    if (paths.TABLES / paths.SCHEMA / "ps_broker_raw").exists() or (
        paths.KAFKA_DATA / "meta.properties"
    ).exists():
        log("Local data exists. The protocol needs a fresh topic: run `local/rt clean` first.")
        return 2
    checks: list[tuple[str, bool, str]] = []

    def check(name: str, passed: bool, detail: str = "") -> None:
        checks.append((name, passed, detail))
        log(f"{'PASS' if passed else 'FAIL'}  {name}{'  ' + detail if detail else ''}")

    try:
        log("starting Kafka, the SQL endpoint and the order pipeline")
        bring_up([ORDERS], max_hours=0.5)
        topic = CONTRACTS["orders"].topic

        for name in ("01_initial.jsonl", "02_changes.jsonl"):
            publish.publish_file(FIXTURES / name, topic, "order_id")
            ok, seconds, rows = wait_for(LIVE_ORDERS, EXPECTED_ORDERS[name])
            check(f"{name}: live orders as expected", ok, f"after {seconds:.0f}s" if ok else f"got {rows}")

        log("pausing the pipeline, publishing 03_replay.jsonl, resuming without a reset")
        services.stop(services.PIPELINE)
        publish.publish_file(FIXTURES / "03_replay.jsonl", topic, "order_id")
        time.sleep(3)
        unchanged = [tuple(row) for row in endpoint.query(LIVE_ORDERS)] == EXPECTED_ORDERS["02_changes.jsonl"]
        check("paused pipeline leaves the view unchanged", unchanged)
        services.start_pipeline([ORDERS])
        ok, seconds, rows = wait_for(LIVE_ORDERS, EXPECTED_ORDERS["03_replay.jsonl"])
        check(
            "03_replay.jsonl: late update ignored, deleted order stays deleted, new order added",
            ok,
            f"after {seconds:.0f}s" if ok else f"got {rows}",
        )
        both = (
            "SELECT 'query' AS path, * FROM ps_orders_by_query UNION ALL "
            "SELECT 'cdc' AS path, * FROM ps_orders_by_cdc ORDER BY order_id, path"
        )
        rows = [tuple(row) for row in endpoint.query(both)]
        agree = rows[0::2] == [("cdc", *row[1:]) for row in rows[1::2]] and len(rows) == 6
        check("read-time ranking and maintained state agree row by row", agree, "" if agree else str(rows))

        publish.publish_file(FIXTURES / "invalid.jsonl", topic, "order_id")
        counts = "SELECT (SELECT count(*) FROM ps_broker_raw), (SELECT count(*) FROM ps_order_changes)"
        ok, seconds, rows = wait_for(counts, [(10, 9)])
        check("invalid.jsonl: ten raw messages, nine accepted changes", ok, "" if ok else f"got {rows}")
        ok, _, rows = wait_for(LIVE_ORDERS, EXPECTED_ORDERS["03_replay.jsonl"], timeout=20)
        check("invalid message leaves the live orders unchanged", ok, "" if ok else f"got {rows}")
        time.sleep(6)  # let the last micro-batch report its expectation counters
        totals = expectation_totals()
        failed = totals.get("ps_order_changes.valid_change.failed_records")
        passed = totals.get("ps_order_changes.valid_change.passed_records")
        check(
            "expectation valid_change: nine passed, one failed",
            (passed, failed) == (9, 1),
            f"passed={passed} failed={failed}",
        )
        rejected = endpoint.query(
            "SELECT cast(payload AS STRING) FROM ps_broker_raw r WHERE NOT EXISTS (SELECT 1 FROM "
            "ps_order_changes c WHERE c.source_partition = r.source_partition "
            "AND c.source_offset = r.source_offset)"
        )
        check(
            "rejected message is still readable in Bronze", len(rejected) == 1 and '"bad1"' in rejected[0][0]
        )

        result = dbt_local.run(["build", *dbt_local.select_args([ORDERS])], capture=True)
        summary = [line for line in result.stdout.splitlines() if "PASS=" in line]
        check(
            "dbt build of the order models and tests",
            result.returncode == 0,
            summary[-1].split("Done. ")[-1] if summary else result.stdout[-300:],
        )
    finally:
        if not keep_up:
            services.stop_all()
            log("stopped all services")
    failed_checks = [name for name, passed, _ in checks if not passed]
    log(f"{len(checks) - len(failed_checks)} of {len(checks)} checks passed")
    return 1 if failed_checks else 0


# --- timed Bluesky run -------------------------------------------------------------------------


class Timeline:
    def __init__(self, path: Path):
        self.path = path

    def mark(self, phase: str, **details) -> None:
        log(f"phase: {phase} {details if details else ''}")
        with open(self.path, "a", encoding="utf-8") as out:
            out.write(json.dumps({"at_ms": int(time.time() * 1000), "phase": phase, **details}) + "\n")


def _bridge(*extra: str) -> None:
    services.start(services.BRIDGE, [sys.executable, "-m", "rtlocal.jetstream_bridge", *extra])


def _bridge_stats() -> dict:
    stats = paths.LOGS / "bridge_stats.jsonl"
    try:
        return json.loads(stats.read_text(encoding="utf-8").splitlines()[-1])
    except (FileNotFoundError, IndexError, ValueError):
        return {}


PROBE_ARGS = ("--contract", "bluesky", "--timeout", "300")


class Supervisor:
    """Restart a service that stopped on its own, the way a continuous job restarts a failed run.

    Every restart is written to the timeline, so the report shows it instead of hiding it.
    """

    def __init__(self, timeline: Timeline, probe_csv: Path, marker_interval: float):
        self.timeline, self.probe_csv, self.marker_interval = timeline, probe_csv, marker_interval
        self.expected: set[str] = set()

    def start_probe(self) -> None:
        services.start(
            services.PROBE,
            [
                sys.executable,
                "-m",
                "rtlocal.probe",
                *PROBE_ARGS,
                "--interval",
                str(self.marker_interval),
                "--output",
                str(self.probe_csv),
            ],
        )
        self.expected.add(services.PROBE)

    def check(self) -> None:
        if not services.is_running(services.ENDPOINT):
            self.timeline.mark("sql_endpoint_restarted")
            services.start_endpoint()
        if services.PIPELINE in self.expected and not services.is_running(services.PIPELINE):
            self.timeline.mark("pipeline_restarted_after_failure")
            services.start_pipeline([ORDERS, BLUESKY])
        if services.BRIDGE in self.expected and not services.is_running(services.BRIDGE):
            self.timeline.mark("bridge_restarted_after_failure")
            _bridge("--resume")
        if services.PROBE in self.expected and not services.is_running(services.PROBE):
            self.timeline.mark("probe_restarted_after_failure")
            self.start_probe()

    def wait(self, seconds: float) -> None:
        deadline = time.time() + seconds
        while time.time() < deadline:
            self.check()
            time.sleep(min(5.0, max(0.0, deadline - time.time())))

    def wait_feed_caught_up(self, limit: float = 600.0) -> float:
        """Seconds until the bridge reports a feed lag under five seconds."""
        started = time.time()
        self.wait(12)
        while time.time() - started < limit:
            lag = _bridge_stats().get("feed_lag_s")
            if lag is not None and lag < 5:
                return time.time() - started
            self.wait(2)
        return float("nan")

    def wait_pipeline_drained(self, limit: float = 900.0) -> float:
        """Seconds until Bronze holds every message of the topic and the other flows went quiet."""
        from confluent_kafka import Consumer, TopicPartition

        topic = CONTRACTS["bluesky"].topic
        consumer = Consumer({"bootstrap.servers": paths.BOOTSTRAP, "group.id": "ps-local-drain-check"})
        try:
            partitions = consumer.list_topics(topic, timeout=15).topics[topic].partitions
            total = sum(
                consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=15)[1] for p in partitions
            )
        finally:
            consumer.close()
        started = time.time()
        quiet_since = None
        last = None
        while time.time() - started < limit:
            self.check()
            try:
                current = tuple(
                    endpoint.query(
                        "SELECT (SELECT count(*) FROM ps_bsky_raw), (SELECT count(*) FROM ps_bsky_changes), "
                        "(SELECT count(*) FROM ps_bsky_records_current__cdc_state)"
                    )[0]
                )
            except Exception as error:
                log(f"drain check failed, retrying: {str(error).splitlines()[0][:120]}")
                time.sleep(4)
                continue
            if current[0] >= total and current == last:
                quiet_since = quiet_since or time.time()
                if time.time() - quiet_since >= 20:
                    return time.time() - started
            else:
                quiet_since = None
            last = current
            time.sleep(4)
        return float("nan")


def timed_run(args) -> int:
    if any(services.is_running(name) for name in services.ALL):
        log("Services are running. Stop them with `local/rt down` first.")
        return 2
    has_data = (paths.KAFKA_DATA / "meta.properties").exists()
    if has_data and not args.continue_run:
        log("Local data exists. Run `local/rt clean` first, or pass --continue-run to keep it.")
        return 2
    planned = (args.steady_minutes + args.outage_minutes + 3 * args.settle_minutes + 25) / 60
    if planned > 2.9:
        log(f"The plan needs about {planned:.1f} hours. Keep it under 3: shorten --steady-minutes.")
        return 2
    run_dir = paths.RESULTS / time.strftime("run-%Y%m%d-%H%M%S")
    run_dir.mkdir(parents=True)
    timeline = Timeline(run_dir / "timeline.jsonl")
    supervisor = Supervisor(timeline, run_dir / "probe-bluesky.csv", args.marker_interval)
    status = 1
    try:
        timeline.mark("start", plan=vars(args) | {"run": None}, continued=has_data)
        bring_up([ORDERS, BLUESKY], max_hours=args.max_hours)
        supervisor.expected.add(services.PIPELINE)
        if has_data:  # the time since the last run is one long producer outage
            timeline.mark("catch_up_after_outage")
            _bridge("--resume")
            supervisor.expected.add(services.BRIDGE)
            supervisor.start_probe()
            caught_up = supervisor.wait_feed_caught_up()
            timeline.mark("steady", feed_caught_up_s=round(caught_up, 1))
        else:
            _bridge()
            supervisor.expected.add(services.BRIDGE)
            supervisor.start_probe()
            timeline.mark("steady")
        supervisor.wait(args.steady_minutes * 60)

        timeline.mark("producer_outage", minutes=args.outage_minutes)
        supervisor.expected.discard(services.BRIDGE)
        services.stop(services.BRIDGE, timeout=45)
        supervisor.wait(args.outage_minutes * 60)
        timeline.mark("catch_up_after_outage")
        _bridge("--resume")
        supervisor.expected.add(services.BRIDGE)
        caught_up = supervisor.wait_feed_caught_up()
        timeline.mark("steady_after_outage", feed_caught_up_s=round(caught_up, 1))
        supervisor.wait(args.settle_minutes * 60)

        timeline.mark("replay_burst", minutes=args.replay_minutes)
        supervisor.expected.discard(services.BRIDGE)
        services.stop(services.BRIDGE, timeout=45)
        _bridge("--replay-seconds", str(args.replay_minutes * 60))
        supervisor.expected.add(services.BRIDGE)
        caught_up = supervisor.wait_feed_caught_up()
        timeline.mark("steady_after_replay", feed_caught_up_s=round(caught_up, 1))
        supervisor.wait(args.settle_minutes * 60)

        timeline.mark("pipeline_paused", seconds=args.pause_seconds)
        supervisor.expected.discard(services.PIPELINE)
        services.stop(services.PIPELINE)
        supervisor.wait(args.pause_seconds)
        timeline.mark("pipeline_resumed")
        services.start_pipeline([ORDERS, BLUESKY])
        supervisor.expected.add(services.PIPELINE)
        timeline.mark("steady_after_restart")
        supervisor.wait(args.settle_minutes * 60)

        timeline.mark("drain")
        supervisor.expected.difference_update({services.PROBE, services.BRIDGE})
        services.stop(services.PROBE, timeout=150)
        services.stop(services.BRIDGE, timeout=45)
        drained = supervisor.wait_pipeline_drained()
        timeline.mark("verify", drained_s=round(drained, 1))
        counts = endpoint.query(
            "SELECT (SELECT count(*) FROM ps_bsky_raw), (SELECT count(*) FROM ps_bsky_changes), "
            "(SELECT count(DISTINCT event_id) FROM ps_bsky_changes), "
            "(SELECT count(*) FROM ps_bsky_records_current), "
            "(SELECT count(*) FROM ps_bsky_records_current__cdc_state WHERE __deleted)"
        )[0]
        names = ("raw_messages", "accepted_changes", "distinct_changes", "current_records", "tombstones")
        (run_dir / "counts.json").write_text(json.dumps(dict(zip(names, counts, strict=True)), indent=2))
        result = dbt_local.run(["build", *dbt_local.select_args([BLUESKY])], capture=True)
        (run_dir / "dbt_build.log").write_text(result.stdout)
        timeline.mark("done", dbt_returncode=result.returncode)
        status = result.returncode
    except Exception as error:
        timeline.mark("failed", error=f"{type(error).__name__}: {error}"[:500])
        raise
    finally:
        for source in (paths.EVENT_LOG, paths.HEALTH_LOG, paths.LOGS / "bridge_stats.jsonl"):
            if source.exists():
                shutil.copy(source, run_dir / source.name)
        if not args.keep_up:
            services.stop_all()
            log("stopped all services")
        from . import report

        try:
            log(report.write(run_dir))
        except Exception as error:  # the raw files are kept either way
            log(f"report failed: {error}")
    return status
