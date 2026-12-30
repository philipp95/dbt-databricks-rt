import pytest
from rtlocal import lakeflow_sql as ls
from rtlocal import paths

CONFIG = {"ps_bootstrap": "h:9092", "ps_topic": "t", "ps_credential": "c"}


def parse_files(folder, *names):
    pipeline = ls.Pipeline()
    for name in names:
        text = ls.substitute((paths.ROOT / "lakeflow" / folder / name).read_text(encoding="utf-8"), CONFIG)
        ls.parse(text, pipeline)
    return pipeline


def test_strip_comments():
    assert ls.strip_comments("SELECT 1 -- note\nFROM x").split("\n")[1] == "FROM x"
    assert "note" not in ls.strip_comments("SELECT 1 -- note\nFROM x")


def test_comment_marker_inside_quotes_is_kept():
    assert "--" in ls.strip_comments("SELECT '--x'")


def test_split_statements_basic():
    assert ls.split_statements("SELECT 1; SELECT 2;") == ["SELECT 1", "SELECT 2"]


def test_split_ignores_semicolon_in_quotes_parens_comments():
    assert ls.split_statements("SELECT ';'; SELECT 2") == ["SELECT ';'", "SELECT 2"]
    assert ls.split_statements("SELECT f(a;b); SELECT 2") == ["SELECT f(a;b)", "SELECT 2"]
    assert ls.split_statements("SELECT 1 -- a;b\n; SELECT 2") == ["SELECT 1", "SELECT 2"]


def test_unterminated_quote_raises():
    with pytest.raises(ls.UnsupportedStatement):
        ls.split_statements("SELECT 'abc")


def test_parse_orders_files():
    p = parse_files("orders", "broker.sql", "orders.sql")
    assert set(p.tables) == {"ps_broker_raw", "ps_order_changes", "ps_orders_current"}
    (exp,) = p.tables["ps_order_changes"].expectations
    assert exp.name == "valid_change"
    assert exp.action == "drop"
    assert exp.predicate.startswith("event_id IS NOT NULL")
    (flow,) = p.flows
    assert flow.name == "ps_orders_apply_changes"
    assert flow.target == "ps_orders_current"
    assert flow.source == "ps_order_changes"
    assert flow.keys == ("order_id",)
    assert flow.sequence_by == "source_version"
    assert flow.delete_when == "op = 'DELETE'"
    assert flow.columns == ("order_id", "source_version", "status", "amount_cents")


def test_parse_bluesky_files():
    p = parse_files("bluesky", "broker.sql", "records.sql")
    assert set(p.tables) == {"ps_bsky_raw", "ps_bsky_changes", "ps_bsky_records_current"}
    (flow,) = p.flows
    assert flow.keys == ("did", "collection", "rkey")
    assert flow.sequence_by == "rev"
    assert flow.delete_when == "operation = 'delete'"


def test_create_without_or_refresh():
    p = ls.parse("CREATE STREAMING TABLE x AS SELECT 1")
    assert p.tables["x"].query == "SELECT 1"


@pytest.mark.parametrize(
    ("clause", "action"),
    [("", "warn"), (" ON VIOLATION DROP ROW", "drop"), (" ON VIOLATION FAIL UPDATE", "fail")],
)
def test_expectation_actions(clause, action):
    p = ls.parse(f"CREATE STREAMING TABLE x (CONSTRAINT c EXPECT (a > 1){clause}) AS SELECT 1 AS a")
    assert p.tables["x"].expectations[0].action == action


FLOW = "CREATE FLOW f AS AUTO CDC INTO tgt FROM STREAM(src) KEYS (k) {rest}"
TARGET = "CREATE STREAMING TABLE tgt; "


def test_columns_except():
    p = ls.parse(TARGET + FLOW.format(rest="SEQUENCE BY s COLUMNS * EXCEPT (a, b)"))
    flow = p.flows[0]
    assert flow.except_columns == ("a", "b")
    assert flow.columns is None


@pytest.mark.parametrize(
    "sql",
    [
        TARGET + FLOW.format(rest="APPLY AS DELETE WHEN op = 'D'"),
        TARGET + FLOW.format(rest=""),
        TARGET + FLOW.format(rest="SEQUENCE BY s STORED AS SCD TYPE 2"),
        "CREATE MATERIALIZED VIEW m AS SELECT 1",
        "CREATE STREAMING TABLE tgt AS SELECT 1; " + FLOW.format(rest="SEQUENCE BY s"),
        "CREATE STREAMING TABLE x AS SELECT 1; CREATE STREAMING TABLE x AS SELECT 2",
        FLOW.format(rest="SEQUENCE BY s"),
    ],
    ids=[
        "no-sequence",
        "no-clauses",
        "scd2",
        "unknown",
        "target-with-query",
        "duplicate",
        "undeclared-target",
    ],
)
def test_unsupported(sql):
    with pytest.raises(ls.UnsupportedStatement):
        ls.parse(sql)


def test_kafka_calls_options():
    q = (
        "SELECT * FROM STREAM read_kafka(bootstrapServers => 'a:1', subscribe => 't', "
        "`kafka.security.protocol` => 'SASL_SSL', note => 'it''s')"
    )
    ((text, opts),) = ls.kafka_calls(q)
    assert text.startswith("STREAM read_kafka(")
    assert opts == {
        "bootstrapServers": "a:1",
        "subscribe": "t",
        "kafka.security.protocol": "SASL_SSL",
        "note": "it's",
    }


def test_kafka_calls_bad_option():
    with pytest.raises(ls.UnsupportedStatement):
        ls.kafka_calls("STREAM read_kafka(a => 1)")


def test_stream_tables():
    q = "SELECT * FROM STREAM(a) JOIN STREAM( b ) USING (x)"
    assert [name for _, name in ls.stream_tables(q)] == ["a", "b"]


def test_substitute():
    assert ls.substitute("x ${a} ${b}", {"a": "1", "b": "2"}) == "x 1 2"
    with pytest.raises(KeyError):
        ls.substitute("${missing}", {})
