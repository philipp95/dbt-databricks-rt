"""Download the pinned open-source runtime: an Apache Kafka broker and the Spark connector jars.

Every file is verified against a checksum that is stored in this module. Spark itself comes
from the pyspark package in the project environment.
"""

from __future__ import annotations

import hashlib
import shutil
import tarfile
import urllib.request
from pathlib import Path

from . import paths

KAFKA_VERSION = "4.4.0"
KAFKA_TARBALL = f"kafka_2.13-{KAFKA_VERSION}.tgz"
KAFKA_URLS = (
    f"https://dlcdn.apache.org/kafka/{KAFKA_VERSION}/{KAFKA_TARBALL}",
    f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}/{KAFKA_TARBALL}",
)
KAFKA_SHA512 = (
    "f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18"
    "e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb"
)

MAVEN = "https://repo1.maven.org/maven2"
# group, artifact, version, sha256. Delta Lake 4.5.0 is the build for Spark 4.3.
JARS = (
    (
        "io.delta",
        "delta-spark_4.3_2.13",
        "4.5.0",
        "2b764b00df8992ed9443aa7bd2a22c8de3ac09678ffa5b64875fa5f7fbbe8f14",
    ),
    (
        "io.delta",
        "delta-storage",
        "4.5.0",
        "995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e",
    ),
    (
        "io.delta",
        "delta-kernel-api",
        "4.5.0",
        "d691474c217718b14bcfcbd9c9dea93fea5f42dff8b660db9a523dcff5c9488f",
    ),
    (
        "io.delta",
        "delta-kernel-defaults",
        "4.5.0",
        "bce0b1bd18f23084608814d0ad899abc1d8665a31e878796d12339a486c05514",
    ),
    (
        "io.delta",
        "delta-kernel-unitycatalog",
        "4.5.0",
        "0ac854e2f09da48419b2852c56cd850fa70d8776fd45693b8174a95eb79f8044",
    ),
    (
        "io.unitycatalog",
        "unitycatalog-client",
        "0.8.0",
        "c1a4f5b4446807c11be78f2da6ac73d6592d834d25a07f73643922b9dd027724",
    ),
    (
        "io.unitycatalog",
        "unitycatalog-hadoop",
        "0.8.0",
        "a4d1a4198f81023fd9947e7ed021c75ba6a1145d6829ab03cc1b92eba56ded9d",
    ),
    (
        "org.apache.commons",
        "commons-pool2",
        "2.13.1",
        "f77a5060d6936a9144023584232f9de3f2248f1abfe156e9d31795f18770674f",
    ),
    (
        "org.apache.kafka",
        "kafka-clients",
        "3.9.2",
        "014b4ef36884478a932641818b080c36a8f8e2e92dc771e800c9d2694f4f83d8",
    ),
    (
        "org.apache.spark",
        "spark-sql-kafka-0-10_2.13",
        "4.3.0",
        "3e458fbf575e8bcdb58f2f3b1a6c51b60e47a75c627f242bc6911fb04de6939b",
    ),
    (
        "org.apache.spark",
        "spark-token-provider-kafka-0-10_2.13",
        "4.3.0",
        "e36eeca0a3950518567fa8d744e9948880fdc79a478baadad00e305d145d97c9",
    ),
)


def _digest(path: Path, algorithm: str) -> str:
    digest = hashlib.new(algorithm)
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _fetch(urls: tuple[str, ...], target: Path, algorithm: str, expected: str) -> None:
    if target.exists() and _digest(target, algorithm) == expected:
        return
    last_error: Exception | None = None
    for url in urls:
        partial = target.with_suffix(target.suffix + ".part")
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "dbt-databricks-rt-setup"})
            with urllib.request.urlopen(request, timeout=120) as response, open(partial, "wb") as out:
                shutil.copyfileobj(response, out)
            actual = _digest(partial, algorithm)
            if actual != expected:
                raise ValueError(f"{algorithm} mismatch for {url}: got {actual}")
            partial.replace(target)
            return
        except Exception as error:  # try the next mirror
            last_error = error
            partial.unlink(missing_ok=True)
    raise RuntimeError(f"Could not download {target.name}: {last_error}")


def install_kafka() -> Path:
    marker = paths.KAFKA_HOME / "bin" / "kafka-server-start.sh"
    version_file = paths.KAFKA_HOME / ".version"
    if marker.exists() and version_file.exists() and version_file.read_text().strip() == KAFKA_VERSION:
        return paths.KAFKA_HOME
    tarball = paths.DOWNLOADS / KAFKA_TARBALL
    _fetch(KAFKA_URLS, tarball, "sha512", KAFKA_SHA512)
    staging = paths.RUNTIME / "kafka.staging"
    shutil.rmtree(staging, ignore_errors=True)
    with tarfile.open(tarball) as archive:
        archive.extractall(staging, filter="data")
    (extracted,) = list(staging.iterdir())
    shutil.rmtree(paths.KAFKA_HOME, ignore_errors=True)
    extracted.replace(paths.KAFKA_HOME)
    shutil.rmtree(staging, ignore_errors=True)
    version_file.write_text(KAFKA_VERSION + "\n")
    return paths.KAFKA_HOME


def install_jars() -> list[Path]:
    wanted = set()
    for group, artifact, version, sha256 in JARS:
        name = f"{artifact}-{version}.jar"
        url = f"{MAVEN}/{group.replace('.', '/')}/{artifact}/{version}/{name}"
        _fetch((url,), paths.JARS / name, "sha256", sha256)
        wanted.add(name)
    for stale in paths.JARS.glob("*.jar"):
        if stale.name not in wanted:
            stale.unlink()
    return sorted(paths.JARS.glob("*.jar"))


def install() -> None:
    paths.ensure_dirs()
    kafka = install_kafka()
    jars = install_jars()
    print(f"Kafka {KAFKA_VERSION} in {kafka}")
    print(f"{len(jars)} connector jars in {paths.JARS}")


def is_installed() -> bool:
    jars = {f"{artifact}-{version}.jar" for _, artifact, version, _ in JARS}
    present = {path.name for path in paths.JARS.glob("*.jar")}
    return (paths.KAFKA_HOME / "bin" / "kafka-server-start.sh").exists() and jars <= present
