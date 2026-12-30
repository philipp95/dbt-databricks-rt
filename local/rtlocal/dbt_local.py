"""Run dbt against the local SQL endpoint with the same project that deploys to Databricks."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from . import endpoint, paths


def tags_for(pipelines: list[str]) -> list[str]:
    """orders_pipeline -> orders: the dbt models of a feed carry the feed name as a tag."""
    return [key.removesuffix("_pipeline") for key in pipelines]


def select_args(pipelines: list[str]) -> list[str]:
    return ["--select", *[f"tag:{tag}" for tag in tags_for(pipelines)]]


def run(arguments: list[str], capture: bool = False) -> subprocess.CompletedProcess:
    profiles = endpoint.write_dbt_profile()
    env = dict(os.environ, DO_NOT_TRACK="1", DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    command = [
        str(Path(sys.executable).parent / "dbt"),
        *arguments,
        "--project-dir",
        str(paths.ROOT / "dbt"),
        "--profiles-dir",
        profiles,
        "--target",
        "local",
    ]
    return subprocess.run(
        command,
        env=env,
        cwd=paths.ROOT,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.STDOUT if capture else None,
    )
