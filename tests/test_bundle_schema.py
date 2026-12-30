"""Check databricks.yml against the bundle schema of the Databricks CLI, when the CLI is installed.

No workspace is needed: `databricks bundle schema` prints the schema offline. The check catches
misspelled or misplaced keys in a bundle that has not been deployed yet.
"""

import json
import shutil
import subprocess

import pytest
import yaml
from rtlocal import paths

jsonschema = pytest.importorskip("jsonschema")
regex = pytest.importorskip("regex")


def _pattern(_validator, pattern, instance, _schema):
    # The schema uses \p{...} character classes. Python's re cannot compile them, regex can.
    if isinstance(instance, str) and not regex.search(pattern, instance):
        yield jsonschema.ValidationError(f"{instance!r} does not match {pattern!r}")


@pytest.fixture(scope="module")
def validator():
    cli = shutil.which("databricks")
    if cli is None:
        pytest.skip("the Databricks CLI is not installed")
    result = subprocess.run([cli, "bundle", "schema"], capture_output=True, text=True)
    if result.returncode != 0:
        pytest.skip("this databricks command cannot print the bundle schema")
    cls = jsonschema.validators.extend(jsonschema.Draft202012Validator, {"pattern": _pattern})
    return cls(json.loads(result.stdout))


@pytest.fixture(scope="module")
def bundle():
    return yaml.safe_load((paths.ROOT / "databricks.yml").read_text(encoding="utf-8"))


def test_bundle_matches_the_cli_schema(validator, bundle):
    errors = [
        f"{'/'.join(map(str, e.absolute_path))}: {e.message[:200]}" for e in validator.iter_errors(bundle)
    ]
    assert errors == []


@pytest.mark.parametrize(
    "path, key",
    [
        (("resources", "jobs", "orders_continuous", "continuous"), "pause_statuss"),
        (("resources", "pipelines", "orders_pipeline"), "serverles"),
        (("resources", "pipelines", "bluesky_pipeline", "libraries", 0), "globb"),
    ],
)
def test_the_schema_check_notices_a_misspelled_key(validator, bundle, path, key):
    broken = json.loads(json.dumps(bundle))
    node = broken
    for part in path:
        node = node[part]
    node[key] = "x"
    assert list(validator.iter_errors(broken))
