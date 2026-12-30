"""Start, stop and inspect the local processes: Kafka, the pipeline, the SQL endpoint and helpers.

Every process runs in its own session with a PID file, is bound to 127.0.0.1 and is stopped by
`down`. A watchdog process stops everything at a deadline even if nobody is watching.
"""

from __future__ import annotations

import base64
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

from . import install, paths

KAFKA, ENDPOINT, PIPELINE, BRIDGE, PROBE, WATCHDOG = (
    "kafka",
    "sql-endpoint",
    "pipeline",
    "bridge",
    "probe",
    "watchdog",
)
ALL = (PROBE, BRIDGE, PIPELINE, ENDPOINT, KAFKA)  # stop order

KAFKA_PROPERTIES = """\
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers={controller}
listeners=PLAINTEXT://{bootstrap},CONTROLLER://{controller}
advertised.listeners=PLAINTEXT://{bootstrap}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={data}
num.partitions=3
offsets.topic.replication.factor=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=6
log.segment.bytes=134217728
log.retention.check.interval.ms=300000
auto.create.topics.enable=false
"""


def _pid_file(name: str) -> Path:
    return paths.PIDS / f"{name}.pid"


def _stat(pid: int) -> list[str] | None:
    """Fields of /proc/<pid>/stat after the command name: state is [0], pgrp [2], starttime [19]."""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (OSError, IndexError):
        return None


def pid_of(name: str) -> int | None:
    """PID of a running service. The recorded start time guards against a reused PID."""
    try:
        pid, started = _pid_file(name).read_text().split()
    except (FileNotFoundError, ValueError):
        return None
    stat = _stat(int(pid))
    if stat is None or stat[0] == "Z" or stat[19] != started:
        return None
    return int(pid)


def is_running(name: str) -> bool:
    return pid_of(name) is not None


def base_env() -> dict[str, str]:
    env = dict(os.environ)
    java = paths.java_home()
    if java:
        env["JAVA_HOME"] = java
        env["PATH"] = f"{java}/bin:" + env.get("PATH", "")
    env["SPARK_HOME"] = str(paths.spark_home())
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYTHONUNBUFFERED"] = "1"
    return env


def start(name: str, command: list[str], env: dict[str, str] | None = None, nice: int = 5) -> int:
    if is_running(name):
        raise RuntimeError(f"{name} is already running (pid {pid_of(name)})")
    paths.ensure_dirs()
    with open(paths.LOGS / f"{name}.log", "ab") as log:
        process = subprocess.Popen(
            ["nice", "-n", str(nice), *command],
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env or base_env(),
            cwd=paths.ROOT,
            start_new_session=True,
        )
    stat = _stat(process.pid)
    _pid_file(name).write_text(f"{process.pid} {stat[19] if stat else 0}\n")
    return process.pid


def _session_members(leader: int) -> list[int]:
    """Processes that still belong to the process group a service was started in."""
    members = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            stat = _stat(int(entry.name))
            if stat and stat[0] != "Z" and stat[2] == str(leader):
                members.append(int(entry.name))
    return members


def stop(name: str, timeout: float = 40.0) -> bool:
    """Ask the process to stop, then kill what is left of its process group. True if it ran."""
    pid = pid_of(name)
    if pid is None:
        _pid_file(name).unlink(missing_ok=True)
        return False
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    deadline = time.time() + timeout
    while time.time() < deadline and pid_of(name) is not None:
        time.sleep(0.25)
    if _session_members(pid):  # the leader ignored SIGTERM or left children behind
        try:
            os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    _pid_file(name).unlink(missing_ok=True)
    return True


def port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def wait_until(predicate, timeout: float, what: str, service: str | None = None) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        if service and not is_running(service):
            raise RuntimeError(f"{service} stopped while waiting for {what}. See {paths.LOGS}/{service}.log")
        time.sleep(0.5)
    raise TimeoutError(f"Timed out after {timeout:.0f}s waiting for {what}")


def _host_port(address: str) -> tuple[str, int]:
    host, port = address.rsplit(":", 1)
    return host, int(port)


# --- Kafka -----------------------------------------------------------------------------------


def start_kafka() -> None:
    if is_running(KAFKA):
        return
    if not install.is_installed():
        raise RuntimeError("Run `local/rt setup` first")
    config = paths.STATE / "kafka.properties"
    config.write_text(
        KAFKA_PROPERTIES.format(bootstrap=paths.BOOTSTRAP, controller=paths.CONTROLLER, data=paths.KAFKA_DATA)
    )
    env = base_env()
    env["KAFKA_HEAP_OPTS"] = "-Xms256m -Xmx768m"
    env["LOG_DIR"] = str(paths.LOGS / "kafka")
    if not (paths.KAFKA_DATA / "meta.properties").exists():
        cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        subprocess.run(
            [
                str(paths.KAFKA_HOME / "bin" / "kafka-storage.sh"),
                "format",
                "--standalone",
                "-t",
                cluster_id,
                "-c",
                str(config),
            ],
            check=True,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
        )
    start(KAFKA, [str(paths.KAFKA_HOME / "bin" / "kafka-server-start.sh"), str(config)], env, nice=0)
    wait_until(lambda: port_open(*_host_port(paths.BOOTSTRAP)), 90, "the Kafka broker", KAFKA)


def ensure_topics(topics: list[str], partitions: int = 3) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": paths.BOOTSTRAP})
    existing = set(admin.list_topics(timeout=15).topics)
    missing = [
        NewTopic(topic, num_partitions=partitions, replication_factor=1)
        for topic in topics
        if topic not in existing
    ]
    if not missing:
        return
    for topic, future in admin.create_topics(missing).items():
        future.result(timeout=30)
        print(f"created topic {topic}")


# --- SQL endpoint ----------------------------------------------------------------------------


def start_endpoint(cores: int = 2, memory: str = "3g") -> None:
    if is_running(ENDPOINT):
        return
    data = paths.SQL_ENDPOINT_DATA
    command = [
        str(paths.spark_home() / "bin" / "spark-submit"),
        "--class",
        "org.apache.spark.sql.hive.thriftserver.HiveThriftServer2",
        "--name",
        "ps-local-sql-endpoint",
        "--master",
        f"local[{cores}]",
        "--driver-memory",
        memory,
        "--conf",
        f"spark.driver.extraClassPath={paths.JARS}/*",
        "--conf",
        "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf",
        "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "--conf",
        f"spark.sql.warehouse.dir={data}/warehouse",
        "--conf",
        (
            "spark.hadoop.javax.jdo.option.ConnectionURL="
            f"jdbc:derby:;databaseName={data}/metastore_db;create=true"
        ),
        "--conf",
        (
            f"spark.driver.extraJavaOptions=-Dderby.system.home={data}/derby "
            f"-Dderby.stream.error.file={paths.LOGS}/derby.log"
        ),
        "--conf",
        "spark.driver.bindAddress=127.0.0.1",
        "--conf",
        "spark.driver.host=127.0.0.1",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.ui.showConsoleProgress=false",
        "--conf",
        "spark.log.level=WARN",
        "--conf",
        "spark.sql.session.timeZone=UTC",
        "--conf",
        f"spark.sql.shuffle.partitions={cores}",
        "--conf",
        "spark.databricks.delta.snapshotPartitions=1",
        "--hiveconf",
        f"hive.server2.thrift.port={paths.SQL_PORT}",
        "--hiveconf",
        f"hive.server2.thrift.bind.host={paths.SQL_HOST}",
        "spark-internal",
    ]
    start(ENDPOINT, command)
    wait_until(lambda: port_open(paths.SQL_HOST, paths.SQL_PORT), 120, "the SQL endpoint", ENDPOINT)


# --- pipeline --------------------------------------------------------------------------------


def start_pipeline(pipelines: list[str]) -> None:
    from .pipeline import READY_FILE

    if is_running(PIPELINE):
        return
    READY_FILE.unlink(missing_ok=True)
    command = [sys.executable, "-m", "rtlocal.pipeline"]
    for key in pipelines:
        command += ["--pipeline", key]
    start(PIPELINE, command)
    wait_until(READY_FILE.exists, 240, "the pipeline flows", PIPELINE)


def pipeline_info() -> dict | None:
    from .pipeline import READY_FILE

    try:
        return json.loads(READY_FILE.read_text())
    except (FileNotFoundError, ValueError):
        return None


# --- shutdown --------------------------------------------------------------------------------


def stop_all(include_watchdog: bool = True) -> list[str]:
    stopped = [name for name in ALL if stop(name)]
    if include_watchdog and stop(WATCHDOG, timeout=5):
        stopped.append(WATCHDOG)
    return stopped


def listening_ports() -> dict[str, bool]:
    return {
        f"kafka {paths.BOOTSTRAP}": port_open(*_host_port(paths.BOOTSTRAP)),
        f"kafka controller {paths.CONTROLLER}": port_open(*_host_port(paths.CONTROLLER)),
        f"sql endpoint {paths.SQL_HOST}:{paths.SQL_PORT}": port_open(paths.SQL_HOST, paths.SQL_PORT),
    }
