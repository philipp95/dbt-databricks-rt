"""Latency probe: publish a unique marker, then ask the SQL endpoint for it until it shows.

The probe plays the consuming app. Every marker travels the same topic, the same pipeline flows
and the same dbt view as real traffic. Its delay is the time from publishing until the first
response that contains it. The output is one CSV row per marker, in the format local/score.py reads.
"""

from __future__ import annotations

import argparse
import csv
import signal
import sys
import time
from pathlib import Path

from . import endpoint, paths, publish
from .contracts import CONTRACTS

FIELDS = ("marker_id", "produced_ms", "raw_ms", "changes_ms", "visible_ms", "polls", "last_query_ms")


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class Probe:
    def __init__(
        self, contract, view: str | None, interval: float, poll: float, timeout: float, output: Path
    ):
        self.contract, self.view = contract, view
        self.interval, self.poll, self.timeout = interval, poll, timeout
        self.output = output
        self.pending: dict[str, dict] = {}
        self.producer = publish.producer(**{"linger.ms": 0})
        self.connection = None
        self.closed = 0
        self.stop = False

    def _write(self, row: dict) -> None:
        new = not self.output.exists()
        with open(self.output, "a", newline="", encoding="utf-8") as out:
            writer = csv.DictWriter(out, fieldnames=FIELDS)
            if new:
                writer.writeheader()
            writer.writerow({field: row.get(field, "") for field in FIELDS})
        self.closed += 1

    def publish_marker(self) -> None:
        marker_id = now_ms()
        produced = now_ms()
        marker = self.contract.marker(marker_id, produced)
        self.producer.produce(self.contract.topic, value=marker.value, key=marker.key)
        self.producer.flush(10)
        self.pending[marker.token] = {"marker_id": marker_id, "produced_ms": produced, "polls": 0}

    def _cursor(self):
        if self.connection is None:
            self.connection = endpoint.connect(paths.SCHEMA)
        return self.connection.cursor()

    def poll_once(self) -> None:
        tokens = sorted(self.pending)
        oldest = min(row["produced_ms"] for row in self.pending.values())
        sql = self.contract.lookup_sql(tokens, oldest, self.view)
        started = now_ms()
        try:
            cursor = self._cursor()
            try:
                cursor.execute(sql)
                rows = cursor.fetchall()
            finally:
                cursor.close()  # an open cursor keeps its whole operation alive on the server
        except Exception as error:  # the endpoint may be restarting: reconnect on the next poll
            print(f"poll failed: {str(error).splitlines()[0][:200]}", flush=True)
            try:
                if self.connection is not None:
                    self.connection.close()
            except Exception:
                pass
            self.connection = None
            rows = []
        answered = now_ms()
        for row in self.pending.values():
            row["polls"] += 1
            row["last_query_ms"] = answered - started
        for stage, token in rows:
            row = self.pending.get(token)
            column = {"raw": "raw_ms", "changes": "changes_ms", "view": "visible_ms"}[stage]
            if row is not None and column not in row:
                row[column] = answered
        for token in tokens:
            row = self.pending[token]
            if "visible_ms" in row or answered - row["produced_ms"] > self.timeout * 1000:
                self._write(row)
                del self.pending[token]

    def run(self, count: int | None, duration: float | None) -> None:
        started = time.time()
        next_publish = started
        published = 0
        while True:
            now = time.time()
            publishing = (
                not self.stop
                and (count is None or published < count)
                and (duration is None or now - started < duration)
            )
            if publishing and now >= next_publish:
                self.publish_marker()
                published += 1
                next_publish += self.interval
            if self.pending:
                tick = time.time()
                self.poll_once()
                time.sleep(max(0.0, self.poll - (time.time() - tick)))
            elif publishing:
                time.sleep(min(0.2, max(0.0, next_publish - time.time())))
            else:
                break
        print(f"probe finished: {published} markers published, {self.closed} rows written", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--contract", choices=sorted(CONTRACTS), default="bluesky")
    parser.add_argument("--view", help="View to observe instead of the contract's live view")
    parser.add_argument("--interval", type=float, default=15.0, help="Seconds between markers")
    parser.add_argument("--poll", type=float, default=1.0, help="Seconds between lookups")
    parser.add_argument(
        "--timeout", type=float, default=120.0, help="Seconds after which a marker is written as missing"
    )
    parser.add_argument("--count", type=int, help="Stop after this many markers")
    parser.add_argument("--duration", type=float, help="Stop publishing after this many seconds")
    parser.add_argument("--output", type=Path, required=True, help="CSV file to append to")
    args = parser.parse_args(argv)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    probe = Probe(CONTRACTS[args.contract], args.view, args.interval, args.poll, args.timeout, args.output)

    def request_stop(*_):
        probe.stop = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    probe.run(args.count, args.duration)
    return 0


if __name__ == "__main__":
    sys.exit(main())
