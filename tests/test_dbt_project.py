"""The dbt project must parse with the Databricks adapter, without a workspace.

`dbt parse` renders every model, source and test offline. It proves that the project the local
emulation runs through dbt-spark is also a valid dbt-databricks project.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from rtlocal import paths

DBT = Path(sys.executable).parent / "dbt"


@pytest.fixture(scope="module")
def manifest(tmp_path_factory):
    if not DBT.exists():
        pytest.skip("dbt is not installed in this environment")
    work = tmp_path_factory.mktemp("dbt")
    shutil.copy(paths.ROOT / "dbt" / "profiles.example.yml", work / "profiles.yml")
    env = dict(
        os.environ,
        DO_NOT_TRACK="1",
        BUNDLE_VAR_catalog="sandbox_catalog",
        BUNDLE_VAR_schema="rt_pilot",
        PS_DBT_HOST="adb-0.0.azuredatabricks.net",
        PS_DBT_HTTP_PATH="/sql/1.0/warehouses/0",
    )
    command = [
        str(DBT),
        "parse",
        "--target",
        "dev",
        "--project-dir",
        str(paths.ROOT / "dbt"),
        "--profiles-dir",
        str(work),
        "--target-path",
        str(work / "target"),
        "--log-path",
        str(work / "logs"),
    ]
    result = subprocess.run(command, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout[-2000:]
    return json.loads((work / "target" / "manifest.json").read_text(encoding="utf-8"))


def test_project_parses_with_the_databricks_adapter(manifest):
    assert manifest["metadata"]["adapter_type"] == "databricks"


def test_every_model_is_a_view_in_the_bundle_schema(manifest):
    models = [node for node in manifest["nodes"].values() if node["resource_type"] == "model"]
    assert {model["name"] for model in models} == {
        "ps_orders_by_cdc",
        "ps_orders_by_query",
        "ps_live_orders",
        "ps_bsky_records_by_cdc",
        "ps_bsky_records_by_query",
        "ps_bsky_live_collections",
        "ps_bsky_live_post_engagement",
    }
    for model in models:
        assert model["config"]["materialized"] == "view"
        assert (model["database"], model["schema"]) == ("sandbox_catalog", "rt_pilot")
        assert model["tags"] in (["orders"], ["bluesky"])


def test_sources_point_at_the_pipeline_tables(manifest):
    sources = {source["name"]: source for source in manifest["sources"].values()}
    assert set(sources) == {
        "ps_order_changes",
        "ps_orders_current",
        "ps_bsky_changes",
        "ps_bsky_records_current",
    }
    for source in sources.values():
        assert (source["database"], source["schema"]) == ("sandbox_catalog", "rt_pilot")


def test_every_test_belongs_to_one_feed(manifest):
    tests = [node for node in manifest["nodes"].values() if node["resource_type"] == "test"]
    assert len(tests) == 13
    for test in tests:
        assert set(test["tags"]) & {"orders", "bluesky"}, test["name"]
