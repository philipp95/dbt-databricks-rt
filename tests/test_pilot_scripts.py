import json
import subprocess
import sys

import pytest
from rtlocal import paths

ROOT = paths.ROOT
FIELDS = {"event_id", "order_id", "source_version", "op", "status", "amount_cents"}


def run(*args):
    return subprocess.run([sys.executable, *args], cwd=ROOT, capture_output=True, text=True, timeout=60)


def test_check_script():
    r = run("local/check.py")
    assert r.returncode == 0, r.stderr
    assert "Missing row and conflicting version both detected" in r.stdout


def write_csv(tmp_path, rows):
    path = tmp_path / "obs.csv"
    path.write_text("marker_id,produced_ms,visible_ms\n" + "\n".join(rows) + "\n")
    return str(path)


def test_score_ok(tmp_path):
    r = run("local/score.py", write_csv(tmp_path, ["a,1000,5000", "b,2000,30000", "c,3000,62999"]))
    assert r.returncode == 0, r.stderr
    assert "missing=0" in r.stdout


def test_score_missing(tmp_path):
    r = run("local/score.py", write_csv(tmp_path, ["a,1000,5000", "b,2000,"]))
    assert r.returncode == 1
    assert "missing=1" in r.stdout


def test_score_late(tmp_path):
    r = run("local/score.py", write_csv(tmp_path, ["a,1000,5000", "b,2000,62000"]))
    assert r.returncode == 1


def test_make_marker():
    r = run("local/make_marker.py", "1000001")
    assert r.returncode == 0
    body = json.loads(r.stdout)
    assert body["order_id"] == 1000001
    assert body["op"] == "UPSERT"


def test_make_marker_rejects_low_id():
    assert run("local/make_marker.py", "999999").returncode != 0


@pytest.mark.parametrize("name", ["01_initial", "02_changes", "03_replay"])
def test_fixtures(name):
    lines = (ROOT / "fixtures" / f"{name}.jsonl").read_text().splitlines()
    assert lines
    for line in lines:
        assert FIELDS <= set(json.loads(line))


def test_invalid_fixture():
    for line in (ROOT / "fixtures" / "invalid.jsonl").read_text().splitlines():
        assert "source_version" not in json.loads(line)
