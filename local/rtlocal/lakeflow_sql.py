"""Strict reader for the small Lakeflow SQL subset the local emulator can run.

Supported statements (anything else raises ``UnsupportedStatement``):

    CREATE [OR REFRESH] STREAMING TABLE name [(CONSTRAINT c EXPECT (pred) [ON VIOLATION ...], ...)] AS query;
    CREATE [OR REFRESH] STREAMING TABLE name;
    CREATE FLOW flow AS AUTO CDC INTO target FROM STREAM(source) KEYS (...)
        [APPLY AS DELETE WHEN cond] SEQUENCE BY expr [COLUMNS (...) | COLUMNS * EXCEPT (...)]
        [STORED AS SCD TYPE 1];
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field


class UnsupportedStatement(ValueError):
    pass


@dataclass(frozen=True)
class Expectation:
    name: str
    predicate: str
    action: str  # "warn" | "drop" | "fail"


@dataclass(frozen=True)
class StreamingTable:
    name: str
    expectations: tuple[Expectation, ...] = ()
    query: str | None = None


@dataclass(frozen=True)
class AutoCdcFlow:
    name: str
    target: str
    source: str
    keys: tuple[str, ...]
    sequence_by: str
    delete_when: str | None = None
    columns: tuple[str, ...] | None = None
    except_columns: tuple[str, ...] | None = None


@dataclass
class Pipeline:
    tables: dict[str, StreamingTable] = field(default_factory=dict)
    flows: list[AutoCdcFlow] = field(default_factory=list)


def _scan(sql: str):
    """Yield (index, char, depth, in_code) while tracking quotes, parentheses and -- comments."""
    depth, i, n = 0, 0, len(sql)
    quote = None
    while i < n:
        ch = sql[i]
        if quote:
            if ch == quote:
                if quote == "'" and i + 1 < n and sql[i + 1] == "'":
                    yield i, ch, depth, False
                    i += 1
                    yield i, sql[i], depth, False
                    i += 1
                    continue
                quote = None
            yield i, ch, depth, False
        elif ch in ("'", '"', "`"):
            quote = ch
            yield i, ch, depth, False
        elif ch == "-" and sql.startswith("--", i):
            end = sql.find("\n", i)
            end = n if end == -1 else end
            for j in range(i, end):
                yield j, sql[j], depth, None  # None marks comment text
            i = end
            continue
        else:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth < 0:
                    raise UnsupportedStatement("Unbalanced parenthesis")
            yield i, ch, depth, True
        i += 1
    if quote or depth:
        raise UnsupportedStatement("Unterminated quote or parenthesis")


def strip_comments(sql: str) -> str:
    return "".join(ch for _, ch, _, code in _scan(sql) if code is not None)


def split_statements(sql: str) -> list[str]:
    sql = strip_comments(sql)
    out, start = [], 0
    for i, ch, depth, code in _scan(sql):
        if code and ch == ";" and depth == 0:
            out.append(sql[start:i].strip())
            start = i + 1
    out.append(sql[start:].strip())
    return [s for s in out if s]


def _matching_paren(sql: str, open_at: int) -> int:
    """Index of the ')' that closes the '(' at ``open_at``."""
    assert sql[open_at] == "("
    base = None
    for i, ch, depth, code in _scan(sql):
        if i == open_at:
            base = depth - 1
        elif base is not None and code and ch == ")" and depth == base:
            return i
    raise UnsupportedStatement("Unbalanced parenthesis")


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    out, start = [], 0
    for i, ch, depth, code in _scan(text):
        if code and ch == sep and depth == 0:
            out.append(text[start:i].strip())
            start = i + 1
    out.append(text[start:].strip())
    return [p for p in out if p]


def _idents(text: str) -> tuple[str, ...]:
    names = tuple(p.strip().strip("`") for p in text.split(","))
    for name in names:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise UnsupportedStatement(f"Not a plain column name: {name!r}")
    return names


_TABLE_HEAD = re.compile(r"CREATE\s+(?:OR\s+REFRESH\s+)?STREAMING\s+TABLE\s+([A-Za-z_]\w*)\s*", re.I)
_FLOW_HEAD = re.compile(
    r"CREATE\s+FLOW\s+([A-Za-z_]\w*)\s+AS\s+AUTO\s+CDC\s+INTO\s+([A-Za-z_]\w*)\s+"
    r"FROM\s+STREAM\s*\(\s*([A-Za-z_]\w*)\s*\)\s+KEYS\s*\(([^()]*)\)\s*",
    re.I | re.S,
)
_CONSTRAINT = re.compile(r"CONSTRAINT\s+([A-Za-z_]\w*)\s+EXPECT\s*", re.I)
_ACTIONS = {"": "warn", "ON VIOLATION DROP ROW": "drop", "ON VIOLATION FAIL UPDATE": "fail"}
_CLAUSES = ("APPLY AS DELETE WHEN", "SEQUENCE BY", "COLUMNS", "STORED AS SCD TYPE")


def _parse_table(stmt: str) -> StreamingTable:
    m = _TABLE_HEAD.match(stmt)
    name, rest = m.group(1), stmt[m.end() :]
    expectations: list[Expectation] = []
    if rest.startswith("("):
        close = _matching_paren(rest, 0)
        for element in _split_top_level(rest[1:close]):
            cm = _CONSTRAINT.match(element)
            if not cm or not element[cm.end() :].startswith("("):
                raise UnsupportedStatement(f"Only CONSTRAINT ... EXPECT (...) is supported: {element[:60]!r}")
            body = element[cm.end() :]
            end = _matching_paren(body, 0)
            action = " ".join(body[end + 1 :].split()).upper()
            if action not in _ACTIONS:
                raise UnsupportedStatement(f"Unknown expectation action {action!r}")
            expectations.append(Expectation(cm.group(1), " ".join(body[1:end].split()), _ACTIONS[action]))
        rest = rest[close + 1 :].lstrip()
    if not rest:
        if expectations:
            raise UnsupportedStatement("Expectations on a table without a query are not supported")
        return StreamingTable(name)
    am = re.match(r"AS\s+", rest, re.I)
    if not am:
        raise UnsupportedStatement(f"Expected AS <query> after table {name}: {rest[:60]!r}")
    return StreamingTable(name, tuple(expectations), rest[am.end() :].strip())


def _parse_flow(stmt: str) -> AutoCdcFlow:
    m = _FLOW_HEAD.match(stmt)
    rest = stmt[m.end() :]
    # Locate each clause keyword at parenthesis depth 0, in order of appearance.
    upper = rest.upper()
    marks = []
    for i, _, depth, code in _scan(rest):
        if code and depth == 0 and (i == 0 or rest[i - 1].isspace()):
            for clause in _CLAUSES:
                if re.match(clause.replace(" ", r"\s+") + r"\b", upper[i:]):
                    marks.append((i, clause))
    seen = [c for _, c in marks]
    if len(set(seen)) != len(seen) or (marks and marks[0][0] != 0) or (rest.strip() and not marks):
        raise UnsupportedStatement(f"Unsupported AUTO CDC clause layout: {rest[:80]!r}")
    if "SEQUENCE BY" not in seen:
        raise UnsupportedStatement("AUTO CDC requires SEQUENCE BY")
    parts = {}
    ends = [start for start, _ in marks[1:]] + [len(rest)]
    for (start, clause), end in zip(marks, ends, strict=True):
        parts[clause] = re.sub("^" + clause.replace(" ", r"\s+"), "", rest[start:end], flags=re.I).strip()
    if parts.get("STORED AS SCD TYPE", "1") != "1":
        raise UnsupportedStatement("Only SCD TYPE 1 is emulated")
    columns = except_columns = None
    if "COLUMNS" in parts:
        cm = re.fullmatch(r"(\*\s+EXCEPT\s*)?\(([^()]*)\)", parts["COLUMNS"], re.I | re.S)
        if not cm:
            raise UnsupportedStatement(f"Unsupported COLUMNS clause: {parts['COLUMNS']!r}")
        if cm.group(1):
            except_columns = _idents(cm.group(2))
        else:
            columns = _idents(cm.group(2))
    return AutoCdcFlow(
        name=m.group(1),
        target=m.group(2),
        source=m.group(3),
        keys=_idents(m.group(4)),
        sequence_by=" ".join(parts["SEQUENCE BY"].split()),
        delete_when=" ".join(parts["APPLY AS DELETE WHEN"].split())
        if "APPLY AS DELETE WHEN" in parts
        else None,
        columns=columns,
        except_columns=except_columns,
    )


def parse(sql: str, pipeline: Pipeline | None = None) -> Pipeline:
    pipeline = pipeline or Pipeline()
    for stmt in split_statements(sql):
        if _TABLE_HEAD.match(stmt):
            table = _parse_table(stmt)
            if table.name in pipeline.tables:
                raise UnsupportedStatement(f"Table {table.name} is defined twice")
            pipeline.tables[table.name] = table
        elif _FLOW_HEAD.match(stmt):
            pipeline.flows.append(_parse_flow(stmt))
        else:
            raise UnsupportedStatement(f"The local emulator cannot run: {' '.join(stmt.split())[:90]}...")
    for flow in pipeline.flows:
        target = pipeline.tables.get(flow.target)
        if target is None or target.query is not None:
            raise UnsupportedStatement(f"AUTO CDC target {flow.target} must be declared without a query")
    return pipeline


_READ_KAFKA = re.compile(r"STREAM\s+read_kafka\s*\(", re.I)
_STREAM_TABLE = re.compile(r"STREAM\s*\(\s*([A-Za-z_]\w*)\s*\)", re.I)


def kafka_calls(query: str) -> list[tuple[str, dict[str, str]]]:
    """Return (call text, options) for every STREAM read_kafka(...) in a query."""
    out = []
    for m in _READ_KAFKA.finditer(query):
        open_at = m.end() - 1
        close = _matching_paren(query, open_at)
        options = {}
        for arg in _split_top_level(query[open_at + 1 : close]):
            am = re.fullmatch(r"`?([\w.]+)`?\s*=>\s*'((?:[^']|'')*)'", arg, re.S)
            if not am:
                raise UnsupportedStatement(f"read_kafka options must be name => 'literal': {arg!r}")
            options[am.group(1)] = am.group(2).replace("''", "'")
        out.append((query[m.start() : close + 1], options))
    return out


def stream_tables(query: str) -> list[tuple[str, str]]:
    """Return (call text, table name) for every STREAM(table) in a query."""
    return [(m.group(0), m.group(1)) for m in _STREAM_TABLE.finditer(query)]


def substitute(sql: str, config: dict[str, str]) -> str:
    """Resolve ${key} the way pipeline configuration values are interpolated."""

    def repl(m):
        key = m.group(1)
        if key not in config:
            raise KeyError(f"No configuration value for ${{{key}}}")
        return config[key]

    return re.sub(r"\$\{([\w.]+)\}", repl, sql)
