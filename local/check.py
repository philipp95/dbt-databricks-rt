"""Portable fixture and semantic checks. No broker or Databricks connection."""

import json
from pathlib import Path
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
FIELDS = ("event_id", "order_id", "source_version", "op", "status", "amount_cents")


def model(path):
    sql = (ROOT / "dbt" / path).read_text()
    for name in ("ps_order_changes", "ps_orders_current"):
        sql = sql.replace("{{ source('pilot', '" + name + "') }}", name)
    for name in ("ps_orders_by_query", "ps_orders_by_cdc"):
        sql = sql.replace("{{ ref('" + name + "') }}", name)
    assert "{{" not in sql, "Unresolved dbt expression"
    return sql


def main():
    con = sqlite3.connect(":memory:")
    con.execute(
        "CREATE TABLE ps_order_changes (event_id TEXT, order_id INTEGER, "
        "source_version INTEGER, op TEXT, status TEXT, amount_cents INTEGER)"
    )
    # An independent set of expected rows stands in for Lakeflow.
    con.execute(
        "CREATE TABLE ps_orders_current (order_id INTEGER, source_version INTEGER, "
        "status TEXT, amount_cents INTEGER)"
    )
    for name in ("ps_orders_by_query", "ps_orders_by_cdc", "ps_live_orders"):
        con.execute(f"CREATE VIEW {name} AS " + model(f"models/orders/{name}.sql"))
    conflict = model("tests/orders/no_conflicting_versions.sql")
    compare = model("tests/orders/orders_agree.sql")
    states = [
        ("01_initial", [(101, 10, "open", 4000), (102, 10, "paid", 9000)], 9000),
        ("02_changes", [(101, 30, "paid", 4200), (103, 10, "paid", 1800)], 6000),
        ("03_replay", [(101, 30, "paid", 4200), (103, 10, "paid", 1800), (104, 10, "open", 700)], 6000),
    ]
    for stage, expected, paid in states:
        for line in (ROOT / "fixtures" / (stage + ".jsonl")).read_text().splitlines():
            evt = json.loads(line)
            con.execute("INSERT INTO ps_order_changes VALUES (?,?,?,?,?,?)", [evt[key] for key in FIELDS])
        con.execute("DELETE FROM ps_orders_current")
        con.executemany("INSERT INTO ps_orders_current VALUES (?,?,?,?)", expected)
        assert not con.execute(conflict).fetchall()
        assert con.execute("SELECT * FROM ps_orders_by_query ORDER BY order_id").fetchall() == expected
        assert not con.execute(compare).fetchall()
        assert con.execute("SELECT SUM(paid_cents) FROM ps_live_orders").fetchone()[0] == paid
        print(f"{stage} passed, {len(expected)} live orders, {paid} paid cents")
    con.execute("DELETE FROM ps_orders_current WHERE order_id = 104")
    assert con.execute(compare).fetchall() == [(104, 10, "open", 700)]
    con.execute("INSERT INTO ps_order_changes VALUES ('x',101,30,'UPSERT','paid',999)")
    assert con.execute(conflict).fetchall() == [(101, 30)]
    print("Missing row and conflicting version both detected. SQLite checks only.")


if __name__ == "__main__":
    main()
