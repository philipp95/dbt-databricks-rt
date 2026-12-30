import pytest
from rtlocal import bundle, paths

BUNDLE = paths.ROOT / "databricks.yml"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    import os

    for name in list(os.environ):
        if name.startswith("BUNDLE_VAR_"):
            monkeypatch.delenv(name, raising=False)


@pytest.fixture
def specs():
    return bundle.load(BUNDLE, paths.LOCAL_BUNDLE_VARIABLES)


def test_two_pipelines(specs):
    assert set(specs) == {"orders_pipeline", "bluesky_pipeline"}


def test_orders_spec(specs):
    spec = specs["orders_pipeline"]
    v = paths.LOCAL_BUNDLE_VARIABLES
    assert spec.name == f"ps-orders-{v['catalog']}-{v['schema']}"
    assert spec.schema == v["schema"]
    assert spec.configuration["ps_topic"] == "orders-pilot"
    folder = paths.ROOT / "lakeflow" / "orders"
    assert spec.sql_files == tuple(sorted(folder.glob("*.sql")))
    assert len(spec.sql_files) == 2


def test_bluesky_spec(specs):
    spec = specs["bluesky_pipeline"]
    assert spec.configuration["ps_topic"] == "bsky-commits"
    assert spec.configuration["ps_bootstrap"] == specs["orders_pipeline"].configuration["ps_bootstrap"]
    folder = paths.ROOT / "lakeflow" / "bluesky"
    assert spec.sql_files == tuple(sorted(folder.glob("*.sql")))


def test_parse_tables(specs):
    assert set(specs["orders_pipeline"].parse().tables) == {
        "ps_broker_raw",
        "ps_order_changes",
        "ps_orders_current",
    }
    assert set(specs["bluesky_pipeline"].parse().tables) == {
        "ps_bsky_raw",
        "ps_bsky_changes",
        "ps_bsky_records_current",
    }


def test_env_overrides_argument(monkeypatch):
    monkeypatch.setenv("BUNDLE_VAR_topic", "from-env")
    specs = bundle.load(BUNDLE, paths.LOCAL_BUNDLE_VARIABLES)
    assert specs["orders_pipeline"].configuration["ps_topic"] == "from-env"


def test_missing_variable_raises():
    with pytest.raises(KeyError):
        bundle.load(BUNDLE, {})
