"""Command line for the local emulation. Run it through the `local/rt` wrapper."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path

from . import bundle, dbt_local, endpoint, install, paths, services, watchdog

MAX_HOURS = 3.0


def _specs() -> dict[str, bundle.PipelineSpec]:
    return bundle.load(paths.ROOT / "databricks.yml", paths.LOCAL_BUNDLE_VARIABLES)


def _selected(args) -> list[str]:
    specs = _specs()
    selected = args.pipeline or list(specs)
    unknown = [key for key in selected if key not in specs]
    if unknown:
        raise SystemExit(f"Unknown pipeline {unknown}. The bundle defines {list(specs)}")
    return selected


def _tail_jsonl(path: Path, wanted: int = 400) -> list[dict]:
    try:
        with open(path, "rb") as handle:
            handle.seek(0, 2)
            handle.seek(max(0, handle.tell() - 400_000))
            lines = handle.read().decode("utf-8", "replace").splitlines()[1:]
    except FileNotFoundError:
        return []
    records = []
    for line in lines[-wanted:]:
        try:
            records.append(json.loads(line))
        except ValueError:
            continue
    return records


def arm_watchdog(hours: float) -> None:
    if services.is_running(services.WATCHDOG):
        return
    deadline = time.time() + min(hours, MAX_HOURS) * 3600
    services.start(
        services.WATCHDOG,
        [sys.executable, "-m", "rtlocal.cli", "_watchdog", "--deadline", str(deadline)],
        nice=0,
    )


def cmd_setup(_args) -> int:
    install.install()
    return 0


def cmd_up(args) -> int:
    if not install.is_installed():
        raise SystemExit("Run `local/rt setup` first")
    selected = _selected(args)
    specs = _specs()
    paths.ensure_dirs()
    arm_watchdog(args.max_hours)
    print("starting Kafka ...", flush=True)
    services.start_kafka()
    services.ensure_topics(sorted({specs[key].configuration["ps_topic"] for key in selected}))
    print("starting the SQL endpoint ...", flush=True)
    services.start_endpoint()
    print(f"starting the pipeline flows of {selected} ...", flush=True)
    services.start_pipeline(selected)
    endpoint.register_tables()
    if not args.no_dbt:
        result = dbt_local.run(["run", *dbt_local.select_args(selected)])
        if result.returncode:
            return result.returncode
    return cmd_status(args)


def cmd_down(_args) -> int:
    stopped = services.stop_all()
    watchdog.DEADLINE_FILE.unlink(missing_ok=True)
    print("stopped: " + (", ".join(stopped) if stopped else "nothing was running"))
    still_open = [name for name, is_open in services.listening_ports().items() if is_open]
    if still_open:
        print("WARNING: still listening: " + ", ".join(still_open))
        return 1
    return 0


def cmd_status(_args) -> int:
    for name in (
        services.KAFKA,
        services.ENDPOINT,
        services.PIPELINE,
        services.BRIDGE,
        services.PROBE,
        services.WATCHDOG,
    ):
        pid = services.pid_of(name)
        print(f"{name:13s} {'running, pid ' + str(pid) if pid else 'stopped'}")
    deadline = watchdog.deadline()
    if deadline and services.is_running(services.WATCHDOG):
        print(
            f"everything stops at {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(deadline))} "
            f"({(deadline - time.time()) / 60:.0f} minutes from now)"
        )
    info = services.pipeline_info()
    if info and services.is_running(services.PIPELINE):
        print(f"pipelines {info['pipelines']} with trigger interval {info['interval']}")
        latest: dict[str, dict] = {}
        for record in _tail_jsonl(paths.EVENT_LOG):
            if record.get("event") == "flow_progress":
                latest[record["flow"]] = record
        for flow, record in latest.items():
            age = time.time() - record["logged_at_ms"] / 1000
            print(
                f"  {flow:28s} last batch {age:5.0f}s ago, {record['num_input_rows']} rows in "
                f"{record['duration_ms'].get('triggerExecution')} ms"
            )
    bridge_stats = _tail_jsonl(paths.LOGS / "bridge_stats.jsonl", 1)
    if bridge_stats and services.is_running(services.BRIDGE):
        last = bridge_stats[-1]
        print(
            f"bridge: {last['events_per_s']} events/s, feed lag {last['feed_lag_s']} s, "
            f"{last['received']} received, {last['failed']} failed"
        )
    health = _tail_jsonl(paths.HEALTH_LOG, 1)
    if health:
        last = health[-1]
        print(
            f"machine: cpu {last['cpu_busy']:.0%} busy, load {last['load1']:.1f}, {last['temperature_c']} C"
        )
    if watchdog.STOP_REASON_FILE.exists():
        print("last automatic stop: " + watchdog.STOP_REASON_FILE.read_text().strip())
    return 0


def cmd_publish(args) -> int:
    from . import publish

    count = publish.publish_file(Path(args.file), args.topic, args.key_field)
    print(f"published {count} messages from {args.file} to {args.topic}")
    return 0


def cmd_bridge(args) -> int:
    if args.action == "stop":
        print("bridge stopped" if services.stop(services.BRIDGE, timeout=45) else "bridge was not running")
        return 0
    command = [sys.executable, "-m", "rtlocal.jetstream_bridge"]
    if args.replay_seconds:
        command += ["--replay-seconds", str(args.replay_seconds)]
    if args.resume:
        command += ["--resume"]
    for collection in args.collection or []:
        command += ["--collection", collection]
    services.ensure_topics([_specs()["bluesky_pipeline"].configuration["ps_topic"]])
    print(f"bridge started, pid {services.start(services.BRIDGE, command)}")
    return 0


def cmd_probe(args) -> int:
    if args.action == "stop":
        stopped = services.stop(services.PROBE, timeout=args.timeout + 15)
        print("probe stopped" if stopped else "probe was not running")
        return 0
    output = Path(args.output) if args.output else paths.RESULTS / f"probe-{args.contract}.csv"
    command = [
        sys.executable,
        "-m",
        "rtlocal.probe",
        "--contract",
        args.contract,
        "--interval",
        str(args.interval),
        "--timeout",
        str(args.timeout),
        "--output",
        str(output),
    ]
    if args.view:
        command += ["--view", args.view]
    if args.duration:
        command += ["--duration", str(args.duration)]
    print(f"probe started, pid {services.start(services.PROBE, command)}, writing {output}")
    return 0


def cmd_dbt(args) -> int:
    return dbt_local.run(args.arguments).returncode


def cmd_sql(args) -> int:
    for row in endpoint.query(args.statement):
        print("\t".join("" if value is None else str(value) for value in row))
    return 0


def cmd_clean(args) -> int:
    running = [name for name in (*services.ALL, services.WATCHDOG) if services.is_running(name)]
    if running:
        raise SystemExit(f"Stop first with `local/rt down`. Still running: {running}")
    targets = [paths.DATA, paths.LOGS, paths.STATE, paths.PIDS, paths.DBT_PROFILES]
    if args.results:
        targets.append(paths.RESULTS)
    for target in targets:
        shutil.rmtree(target, ignore_errors=True)
    print("removed: " + ", ".join(str(target.relative_to(paths.RUNTIME)) for target in targets))
    return 0


def cmd_check_fixtures(args) -> int:
    from . import scenario

    return scenario.fixture_protocol(keep_up=args.keep_up)


def cmd_run_test(args) -> int:
    from . import scenario

    return scenario.timed_run(args)


def cmd_report(args) -> int:
    from . import report

    run_dir = Path(args.run_dir) if args.run_dir else report.latest_run()
    print(report.write(run_dir))
    return 0


def cmd_watchdog(args) -> int:
    watchdog.run(args.deadline)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="local/rt", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")

    commands.add_parser("setup", help="Download Kafka and the Spark connector jars").set_defaults(
        run=cmd_setup
    )

    up = commands.add_parser("up", help="Start Kafka, the SQL endpoint and the pipeline flows")
    up.add_argument("--pipeline", action="append", default=[], help="Bundle pipeline key. Default: all")
    up.add_argument(
        "--max-hours",
        type=float,
        default=MAX_HOURS,
        help=f"Everything is stopped after this long. At most {MAX_HOURS:g}",
    )
    up.add_argument("--no-dbt", action="store_true", help="Do not deploy the dbt views")
    up.set_defaults(run=cmd_up)

    commands.add_parser("down", help="Stop everything").set_defaults(run=cmd_down)
    commands.add_parser("status", help="Show what is running").set_defaults(run=cmd_status)

    publish = commands.add_parser("publish", help="Send a JSON Lines file to a topic")
    publish.add_argument("file")
    publish.add_argument("--topic", default="orders-pilot")
    publish.add_argument("--key-field", default="order_id")
    publish.set_defaults(run=cmd_publish)

    bridge = commands.add_parser("bridge", help="Feed the Bluesky Jetstream into the local topic")
    bridge.add_argument("action", choices=("start", "stop"))
    bridge.add_argument("--replay-seconds", type=float, help="Start in the past: the backlog is a burst")
    bridge.add_argument("--resume", action="store_true", help="Continue from the saved cursor")
    bridge.add_argument("--collection", action="append", help="Collection or namespace wildcard")
    bridge.set_defaults(run=cmd_bridge)

    probe = commands.add_parser("probe", help="Measure how long a marker takes to reach a dbt view")
    probe.add_argument("action", choices=("start", "stop"))
    probe.add_argument("--contract", choices=("orders", "bluesky"), default="bluesky")
    probe.add_argument("--view", help="Observe this view instead of the live view")
    probe.add_argument("--interval", type=float, default=15.0)
    probe.add_argument("--timeout", type=float, default=120.0)
    probe.add_argument("--duration", type=float)
    probe.add_argument("--output")
    probe.set_defaults(run=cmd_probe)

    dbt = commands.add_parser("dbt", help="Run dbt against the local SQL endpoint")
    dbt.add_argument("arguments", nargs=argparse.REMAINDER)
    dbt.set_defaults(run=cmd_dbt)

    sql = commands.add_parser("sql", help="Run one statement on the local SQL endpoint")
    sql.add_argument("statement")
    sql.set_defaults(run=cmd_sql)

    clean = commands.add_parser("clean", help="Delete local data and logs. Downloads stay")
    clean.add_argument("--results", action="store_true", help="Also delete test results")
    clean.set_defaults(run=cmd_clean)

    fixtures = commands.add_parser("check-fixtures", help="Run the order fixture protocol end to end")
    fixtures.add_argument("--keep-up", action="store_true", help="Leave the services running afterwards")
    fixtures.set_defaults(run=cmd_check_fixtures)

    test = commands.add_parser("run-test", help="Run the timed Bluesky test and stop everything")
    test.add_argument("--steady-minutes", type=float, default=75)
    test.add_argument("--outage-minutes", type=float, default=5)
    test.add_argument("--replay-minutes", type=float, default=10)
    test.add_argument("--settle-minutes", type=float, default=8)
    test.add_argument("--pause-seconds", type=float, default=60)
    test.add_argument("--marker-interval", type=float, default=15)
    test.add_argument("--keep-up", action="store_true", help="Leave the services running afterwards")
    test.add_argument(
        "--max-hours",
        type=float,
        default=MAX_HOURS,
        help=f"The watchdog stops everything after this long. At most {MAX_HOURS:g}",
    )
    test.add_argument(
        "--continue-run",
        action="store_true",
        help="Keep the existing local data and resume the feed from its saved cursor",
    )
    test.set_defaults(run=cmd_run_test)

    report = commands.add_parser("report", help="Summarise a test run")
    report.add_argument("run_dir", nargs="?")
    report.set_defaults(run=cmd_report)

    hidden = commands.add_parser("_watchdog")
    hidden.add_argument("--deadline", type=float, required=True)
    hidden.set_defaults(run=cmd_watchdog)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "dbt" and args.arguments[:1] == ["--"]:
        args.arguments = args.arguments[1:]
    return args.run(args)


if __name__ == "__main__":
    sys.exit(main())
