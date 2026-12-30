"""Where the local emulation keeps its downloads, data, logs and results."""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = Path(os.environ.get("PS_LOCAL_RUNTIME", ROOT / ".runtime")).resolve()

DOWNLOADS = RUNTIME / "downloads"
KAFKA_HOME = RUNTIME / "kafka"
JARS = RUNTIME / "jars"
DATA = RUNTIME / "data"
KAFKA_DATA = DATA / "kafka"
TABLES = DATA / "tables"
CHECKPOINTS = DATA / "checkpoints"
SQL_ENDPOINT_DATA = DATA / "sql-endpoint"
LOGS = RUNTIME / "logs"
PIDS = RUNTIME / "pids"
STATE = RUNTIME / "state"
RESULTS = RUNTIME / "results"
DBT_PROFILES = RUNTIME / "dbt"

EVENT_LOG = LOGS / "event_log.jsonl"
HEALTH_LOG = LOGS / "health.jsonl"
MANIFEST = STATE / "manifest.json"

BOOTSTRAP = os.environ.get("PS_LOCAL_BOOTSTRAP", "127.0.0.1:9092")
CONTROLLER = os.environ.get("PS_LOCAL_CONTROLLER", "127.0.0.1:9093")
SQL_HOST = "127.0.0.1"
SQL_PORT = int(os.environ.get("PS_LOCAL_SQL_PORT", "10000"))
SCHEMA = os.environ.get("BUNDLE_VAR_schema", "rt")

# Values the emulator gives the bundle variables. Real deployments set BUNDLE_VAR_* instead.
LOCAL_BUNDLE_VARIABLES = {
    "catalog": "local",
    "schema": SCHEMA,
    "bootstrap": BOOTSTRAP,
    "topic": "orders-pilot",
    "bluesky_topic": "bsky-commits",
    "credential": "not-used-locally",
}


def ensure_dirs() -> None:
    for path in (
        DOWNLOADS,
        JARS,
        KAFKA_DATA,
        TABLES,
        CHECKPOINTS,
        SQL_ENDPOINT_DATA,
        LOGS,
        PIDS,
        STATE,
        RESULTS,
        DBT_PROFILES,
    ):
        path.mkdir(parents=True, exist_ok=True)


def spark_home() -> Path:
    import pyspark

    return Path(pyspark.__file__).resolve().parent


def java_home() -> str | None:
    if os.environ.get("JAVA_HOME"):
        return os.environ["JAVA_HOME"]
    for candidate in ("/usr/lib/jvm/java-21-openjdk-amd64", "/usr/lib/jvm/java-17-openjdk-amd64"):
        if Path(candidate).is_dir():
            return candidate
    return None
