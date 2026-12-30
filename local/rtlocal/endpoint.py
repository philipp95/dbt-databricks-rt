"""Talk to the local SQL endpoint, the stand-in for a Databricks SQL warehouse.

The pipeline process owns the Delta tables as plain folders. This module registers them in the
endpoint's catalog so that dbt and the probe see the same names a Databricks schema would hold.
"""

from __future__ import annotations

import json

from pyhive import hive

from . import paths


def connect(schema: str = "default"):
    return hive.Connection(host=paths.SQL_HOST, port=paths.SQL_PORT, username="local", database=schema)


def query(sql: str, schema: str | None = None) -> list[tuple]:
    connection = connect(schema or paths.SCHEMA)
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            return cursor.fetchall() if cursor.description else []
        finally:
            cursor.close()
    finally:
        connection.close()


def register_tables(schema: str | None = None) -> dict:
    """Create the schema, one external table per pipeline table and one view per AUTO CDC target."""
    schema = schema or paths.SCHEMA
    manifest = json.loads(paths.MANIFEST.read_text(encoding="utf-8"))
    connection = connect()
    try:
        cursor = connection.cursor()
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {schema}")
        for name, path in manifest["tables"].items():
            cursor.execute(
                f"CREATE TABLE IF NOT EXISTS {schema}.`{name}` USING delta LOCATION 'file://{path}'"
            )
        for name, body in manifest["views"].items():
            cursor.execute(f"CREATE OR REPLACE VIEW {schema}.`{name}` AS {body.format(schema=schema)}")
    finally:
        connection.close()
    return manifest


def write_dbt_profile() -> str:
    """Write a profiles.yml with the local target only and return its folder."""
    paths.DBT_PROFILES.mkdir(parents=True, exist_ok=True)
    (paths.DBT_PROFILES / "profiles.yml").write_text(
        "plainsight_realtime_pilot:\n"
        "  target: local\n"
        "  outputs:\n"
        "    local:\n"
        "      type: spark\n"
        "      method: thrift\n"
        f"      host: {paths.SQL_HOST}\n"
        f"      port: {paths.SQL_PORT}\n"
        f"      schema: {paths.SCHEMA}\n"
        "      threads: 2\n"
        "      connect_retries: 2\n",
        encoding="utf-8",
    )
    return str(paths.DBT_PROFILES)
