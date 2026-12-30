"""Bridge the public Bluesky Jetstream to a local Kafka topic.

Jetstream streams every record change on the AT Protocol network as JSON over one WebSocket and
needs no account. The bridge plays the producer team: it publishes each commit frame unchanged,
keyed by the record's at:// URI, so one record always lands in one partition.

Delivery is at-least-once. A reconnect to the same host resumes at the last sequence number,
which repeats one event. A switch to the other host resumes by time a few seconds earlier,
because sequence numbers and timestamps belong to one host. That repeats more events, and the
pipeline has to cope with it.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
import time
from datetime import datetime
from urllib.parse import urlencode

import websockets

from . import paths, publish
from .contracts import BlueskyContract

HOSTS = ("jetstream.us-east.bsky.network", "jetstream.us-west.bsky.network")
ENDPOINT = "/xrpc/network.bsky.jetstream.subscribeEvents"
COLLECTIONS = ("app.bsky.feed.*", "app.bsky.graph.*", "app.bsky.actor.*")
SAME_HOST_RETRIES = 3
CURSOR_FILE = paths.STATE / "bridge_cursor.json"
STATS_FILE = paths.LOGS / "bridge_stats.jsonl"


def event_micros(payload: dict) -> int | None:
    """Microseconds since the epoch of the time Jetstream saw the event."""
    try:
        moment = datetime.fromisoformat(payload["time"].replace("Z", "+00:00"))
    except (KeyError, ValueError, AttributeError):
        return None
    return int(moment.timestamp() * 1_000_000)


def subscribe_url(host: str, collections: tuple[str, ...], cursor: int | None) -> str:
    """The cursor is a sequence number of that host or a time in microseconds."""
    query = [("kinds", "commit")] + [("collections", item) for item in collections]
    if cursor is not None:
        query.append(("cursor", str(cursor)))
    return f"wss://{host}{ENDPOINT}?{urlencode(query)}"


def resume_cursor(host: str, position: dict | None, rewind_micros: int) -> int | None:
    """Where to continue on a host, given the last event that was handled."""
    if position is None:
        return None
    if position.get("host") == host and position.get("seq") is not None:
        return int(position["seq"])
    if position.get("time_us") is not None:
        return int(position["time_us"]) - rewind_micros
    return None


def message_key(payload: dict) -> bytes | None:
    try:
        return BlueskyContract.message_key(payload["did"], payload["collection"], payload["rkey"])
    except KeyError:
        return None


class Bridge:
    def __init__(
        self, topic: str, collections: tuple[str, ...], hosts: tuple[str, ...], rewind_seconds: float
    ):
        self.topic, self.collections, self.hosts = topic, collections, hosts
        self.rewind_micros = int(rewind_seconds * 1_000_000)
        self.producer = publish.producer(**{"linger.ms": 20, "queue.buffering.max.messages": 500_000})
        self.stop = asyncio.Event()
        self.position: dict | None = None  # host, seq and time_us of the last handled event
        self.host: str | None = None
        self.counters = dict.fromkeys(
            ("received", "acknowledged", "failed", "skipped", "bytes", "connects"), 0
        )
        self.operations: dict[str, int] = {}
        self._window_started = time.time()
        self._window = dict(self.counters)

    def _delivered(self, error, _message) -> None:
        self.counters["failed" if error else "acknowledged"] += 1

    def handle(self, frame: str | bytes) -> None:
        data = frame.encode("utf-8") if isinstance(frame, str) else frame
        try:
            payload = json.loads(data)["payload"]
        except (ValueError, KeyError, TypeError):
            self.counters["skipped"] += 1
            return
        key = message_key(payload) if "operation" in payload else None
        if key is None:
            self.counters["skipped"] += 1
            return
        while True:
            try:
                self.producer.produce(self.topic, value=data, key=key, on_delivery=self._delivered)
                break
            except BufferError:  # the local queue is full: let deliveries drain
                self.producer.poll(0.2)
        self.counters["received"] += 1
        self.counters["bytes"] += len(data)
        operation = payload["operation"]
        self.operations[operation] = self.operations.get(operation, 0) + 1
        micros = event_micros(payload)
        if micros is not None:
            self.position = {"host": self.host, "seq": payload.get("seq"), "time_us": micros}
        if self.counters["received"] % 200 == 0:
            self.producer.poll(0)

    def write_stats(self, final: bool = False) -> None:
        now = time.time()
        elapsed = max(now - self._window_started, 1e-6)
        record = {
            "logged_at_ms": int(now * 1000),
            "events_per_s": round((self.counters["received"] - self._window["received"]) / elapsed, 1),
            "kb_per_s": round((self.counters["bytes"] - self._window["bytes"]) / elapsed / 1024, 1),
            "feed_lag_s": (
                round(now - self.position["time_us"] / 1_000_000, 2) if self.position is not None else None
            ),
            "host": self.host,
            "operations": dict(self.operations),
            "final": final,
            **self.counters,
        }
        self._window_started, self._window = now, dict(self.counters)
        with open(STATS_FILE, "a", encoding="utf-8") as out:
            out.write(json.dumps(record) + "\n")
        if self.position is not None:
            CURSOR_FILE.write_text(json.dumps(self.position))

    async def _report(self) -> None:
        while not self.stop.is_set():
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=10)
            except TimeoutError:
                pass
            self.producer.poll(0)
            self.write_stats()

    async def _consume(self, first_cursor: int | None) -> None:
        backoff, failures, index = 1.0, 0, 0
        if self.position and self.position.get("host") in self.hosts:
            index = self.hosts.index(self.position["host"])
        while not self.stop.is_set():
            if failures >= SAME_HOST_RETRIES:  # this host keeps failing: try the next one
                index, failures = index + 1, 0
            self.host = self.hosts[index % len(self.hosts)]
            cursor = resume_cursor(self.host, self.position, self.rewind_micros)
            if cursor is None:
                cursor = first_cursor
            handled_before = self.counters["received"]
            try:
                async with websockets.connect(
                    subscribe_url(self.host, self.collections, cursor),
                    subprotocols=["xrpc.v1.json"],
                    open_timeout=20,
                    close_timeout=2,
                    max_size=8 * 1024 * 1024,
                    ping_interval=20,
                ) as socket:
                    self.counters["connects"] += 1
                    print(f"connected to {self.host} cursor={cursor}", flush=True)
                    while not self.stop.is_set():
                        try:
                            frame = await asyncio.wait_for(socket.recv(), timeout=30)
                        except TimeoutError:
                            raise ConnectionError("no frame for 30 seconds") from None
                        self.handle(frame)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if self.stop.is_set():
                    break
                print(
                    f"disconnected from {self.host}: {type(error).__name__}: {str(error)[:200]}", flush=True
                )
                if self.counters["received"] > handled_before:  # the connection worked for a while
                    failures, backoff = 0, 1.0
                failures += 1
                try:
                    await asyncio.wait_for(self.stop.wait(), timeout=backoff)
                except TimeoutError:
                    pass
                backoff = min(backoff * 2, 30.0)

    async def run(self, first_cursor: int | None, duration: float | None) -> None:
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(signum, self.stop.set)
        if duration:
            loop.call_later(duration, self.stop.set)
        reporter = asyncio.create_task(self._report())
        await self._consume(first_cursor)
        await reporter
        self.producer.flush(30)
        self.write_stats(final=True)
        print(f"bridge stopped: {self.counters}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--topic", default=BlueskyContract.topic)
    parser.add_argument(
        "--collection",
        action="append",
        default=[],
        help=f"Collection or namespace wildcard. Repeat for several. Default: {COLLECTIONS}",
    )
    parser.add_argument("--host", action="append", default=[], help="Jetstream host. Default: both public v2")
    parser.add_argument(
        "--replay-seconds",
        type=float,
        help="Start this many seconds in the past. The backlog arrives as a burst",
    )
    parser.add_argument("--resume", action="store_true", help="Continue from the saved cursor")
    parser.add_argument(
        "--rewind-seconds", type=float, default=5.0, help="How far before the last event a reconnect resumes"
    )
    parser.add_argument("--duration", type=float, help="Stop after this many seconds")
    args = parser.parse_args(argv)

    paths.ensure_dirs()
    bridge = Bridge(
        args.topic, tuple(args.collection) or COLLECTIONS, tuple(args.host) or HOSTS, args.rewind_seconds
    )
    cursor: int | None = None
    if args.replay_seconds:
        cursor = int((time.time() - args.replay_seconds) * 1_000_000)
    elif args.resume and CURSOR_FILE.exists():
        bridge.position = json.loads(CURSOR_FILE.read_text())
    asyncio.run(bridge.run(cursor, args.duration))
    return 0


if __name__ == "__main__":
    sys.exit(main())
