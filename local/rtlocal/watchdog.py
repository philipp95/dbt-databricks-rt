"""Stop the local emulation at a deadline and keep a small health log while it runs.

The watchdog is the reason a forgotten test cannot keep the machine busy: `up` always starts it
with a deadline, and it also stops everything when the CPU stays too hot.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

from . import paths, services

DEADLINE_FILE = paths.STATE / "watchdog.json"
STOP_REASON_FILE = paths.STATE / "last_stop_reason.txt"
SAMPLE_SECONDS = 15
HOT_CELSIUS = 95.0
HOT_SAMPLES = 4  # one minute above the limit


def cpu_times() -> tuple[int, int]:
    fields = [int(value) for value in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
    idle = fields[3] + fields[4]
    return sum(fields), idle


def max_temperature() -> float | None:
    readings = []
    for zone in Path("/sys/class/thermal").glob("thermal_zone*/temp"):
        try:
            readings.append(int(zone.read_text().strip()) / 1000)
        except (OSError, ValueError):
            continue
    return max(readings) if readings else None


def memory_available_mb() -> int | None:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) // 1024
    return None


def deadline() -> float | None:
    try:
        return float(json.loads(DEADLINE_FILE.read_text())["deadline"])
    except (FileNotFoundError, ValueError, KeyError):
        return None


def run(deadline_epoch: float) -> None:
    DEADLINE_FILE.write_text(json.dumps({"deadline": deadline_epoch, "pid": os.getpid()}))
    total, idle = cpu_times()
    hot = 0
    while True:
        time.sleep(SAMPLE_SECONDS)
        new_total, new_idle = cpu_times()
        busy = 1 - (new_idle - idle) / max(new_total - total, 1)
        total, idle = new_total, new_idle
        temperature = max_temperature()
        with open(paths.HEALTH_LOG, "a", encoding="utf-8") as out:
            out.write(
                json.dumps(
                    {
                        "logged_at_ms": int(time.time() * 1000),
                        "cpu_busy": round(busy, 3),
                        "load1": os.getloadavg()[0],
                        "temperature_c": temperature,
                        "memory_available_mb": memory_available_mb(),
                    }
                )
                + "\n"
            )
        hot = hot + 1 if temperature is not None and temperature >= HOT_CELSIUS else 0
        reason = None
        if time.time() >= deadline_epoch:
            reason = "deadline reached"
        elif hot >= HOT_SAMPLES:
            reason = f"CPU at or above {HOT_CELSIUS:.0f} C for a minute"
        if reason:
            STOP_REASON_FILE.write_text(f"{time.strftime('%Y-%m-%d %H:%M:%S')} watchdog: {reason}\n")
            services.stop_all(include_watchdog=False)
            DEADLINE_FILE.unlink(missing_ok=True)
            return
