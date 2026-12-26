"""synth_sql: synth's snapshots and events made set-based, in SQL on a warehouse, for many sources of one schema at
once. Every row is a function of (source, table, key, version): a snapshot is its rows at version 0, a round's events
the versions it writes, and the state they lead to the same function at each key's last version, so the expected
state is computed, not read back from a source. synth.py is the reference: an event written here, read back, is
synth.debezium's for the same row (tests/test_synth_sql.py offline for the SQL, live_synth_sql.py on a warehouse).

    from lfc_change_source import synth_sql
    spec = synth_sql.Spec(tables, rows, ["mssql1.tpce.tpce1", "mssql1.tpce.tpce2"])   # statschema tables, rows at T
    sql = synth_sql.snapshot_sql(spec, "trade", 0, "/Volumes/c/s/v/trade/mssql1.tpce.tpce1")   # one source's file
    for q in synth_sql.round_sql(spec, 1, "`c`.`s`.`_synth_events`"): ...   # the round's events, every source
    q = synth_sql.log_sql(spec, "trade", "`c`.`s`.`_synth_events`", 1, "`c`.`s`.cdc_log")   # into the change log
    q = synth_sql.expected_sql(spec, "trade", "`c`.`s`.`_synth_events`", 2)   # every source's rows after round 2

A round, per table and source (ROUND: model-sql.py's mix): `creates` new keys past the snapshot's, the first of them
updated twice, the second deleted, the third deleted and created again; and `snapshot_updates` keys of the snapshot
updated (spread over its keys by hash, so a MERGE touches the files a real round would); from round 2,
`recent_updates` of the keys the round before created updated (its 4th created key on: rows a real round updates
after their insert, a trade's status). Positions: each source's T,
then each event after it in order (change_lsn for SQL Server, as synth.position writes it).
"""
from __future__ import annotations

from dataclasses import dataclass, field

T0 = 1 << 48          # every source's snapshot position T (change_lsn 00000001:00000000:0000)
ROUND_SPAN = 1 << 32  # a round's positions: T + round * ROUND_SPAN + its event's sequence
KEY_SPAN = 1000       # a round's new keys: rows + round * KEY_SPAN + j (j < creates; more: key_span's)
PLAN_VALUES = 1000    # a round's plan up to this many events a table a source as VALUES, more as range()s
NULL_ONE_IN = 17      # a column that isn't a key is NULL in about one row of 17
EPOCH_US = 946684800000000   # 2000-01-01, the first time a timestamp takes


@dataclass
class Spec:
    """N sources of one schema: tables {name: statschema columns}, rows {name: rows each source has at T}, sources:
    each source's destination prefix (<server>.<database>.<schema>); engine: the events' look (below)."""
    tables: dict
    rows: dict
    sources: list
    seed: int = 0
    creates: int = 3
    snapshot_updates: int = 1
    recent_updates: int = 0   # from round 2: keys the round before created, updated (at most creates - 3)
    # a table's own (creates, snapshot_updates, recent_updates), in place of the three above (a sized shape)
    changes: dict = field(default_factory=dict)
    pads: dict = field(default_factory=dict)   # {table: n}: its PAD column, n characters (a row's width)
    # {table: "ct"}: a gateway reads it by change tracking, each key's net change a read (net_sql); the rest CDC,
    # every change
    capture: dict = field(default_factory=dict)
    database: str = field(default="")
    position: str = "change_lsn"   # the position kind its events carry (POSITIONS: cdc_log.SEQUENCES' names)
    # tables one transaction writes: their events of a (source, order in the round) share one position and land in
    # one statement (TPC-C's new order: order, new_order, order_line), all in one group of counts (changes)
    txn: tuple = ()
    hot_keys: int = 0    # a round's snapshot updates: hot_share percent of them on the first hot_keys keys
    hot_share: int = 0
    before: bool = False   # an update's and a delete's event carries the row before it (value.before)
    # the source engine whose events these look like (formats.GATEWAY_LINES, formats.DEBEZIUM_SOURCE: SQLSERVER,
    # POSTGRESQL, MYSQL, ORACLE): a gateway's cursor grammar, operations and delete columns, Debezium's source block
    # and idempotency_key; "": synth's own shape (a 20-digit gateway cursor, INSERT, every column on a delete)
    engine: str = ""

    def keys(self, table: str) -> list:
        return [c for c in self.tables[table] if c.get("primary_key")]


def engine_columns(engine: str, columns: list) -> list:
    """Columns named as the engine's catalog names them (formats.GATEWAY_ENGINE's names: Oracle's dictionary in upper
    case, PK, DT, OPS); the others as they are."""
    from .formats import GATEWAY_ENGINE
    if not engine or GATEWAY_ENGINE[engine]["names"] != "upper":
        return columns
    return [{**c, "name": c["name"].upper()} for c in columns]


def engine_named(spec: Spec) -> Spec:
    """The spec with its columns named as its engine's catalog names them (engine_columns): both paths then carry
    those names (a change line's schema file, Debezium's key and after). Table names stay as given (a shape names an
    Oracle table in upper case: TRADE like trade). A run's canonical schema takes the same names (its reader reads a
    VARIANT's fields by them, case-sensitive)."""
    from dataclasses import replace
    return replace(spec, tables={t: engine_columns(spec.engine, cols) for t, cols in spec.tables.items()})


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _lit(s: str) -> str:
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def db_type(c: dict) -> str:
    """A statschema column's Databricks type, as the run's silver types it."""
    t = c["type"]
    if t == "decimal":
        return f"DECIMAL({c.get('precision') or 38},{c.get('scale') or 0})"
    return {"long": "BIGINT", "integer": "INT", "short": "SMALLINT", "date": "DATE", "timestamp": "TIMESTAMP_NTZ",
            "boolean": "BOOLEAN", "double": "DOUBLE", "float": "FLOAT", "binary": "BINARY"}.get(t, "STRING")


def value_sql(spec: Spec, table: str, c: dict, src: str, k: str, ver: str) -> str:
    """Column c's typed value in source `src` (an index, SQL) for key k at version ver (SQL): the first key column
    is the key itself (unique), the other key columns fixed; every other column a hash of (seed, table, column,
    source, key, version), NULL about one row in NULL_ONE_IN."""
    keys = spec.keys(table)
    t = c["type"]
    if c.get("primary_key"):   # the first key column: the key; the others: the value key 0 takes
        return _key_value(c, k if keys and c["name"] == keys[0]["name"] else "0")
    h = (f"xxhash64({spec.seed}, {_lit(table)}, {_lit(c['name'])}, CAST({src} AS BIGINT), CAST({k} AS BIGINT), "
         f"CAST({ver} AS BIGINT))")   # typed: xxhash64 hashes an INT and a BIGINT apart
    a = f"abs({h} % 1000000007)"
    if t == "decimal":
        p, s = int(c.get("precision") or 18), int(c.get("scale") or 0)
        v = f"CAST(CAST({a} % {10 ** min(p - 1, 18)} AS DECIMAL({p},0)) / {10 ** s} AS DECIMAL({p},{s}))"
    elif t == "date":
        v = f"date_add(DATE'2000-01-01', CAST({a} % 10000 AS INT))"
    elif t == "timestamp":
        v = f"CAST(timestamp_micros({EPOCH_US} + {a} * 1000003) AS TIMESTAMP_NTZ)"
    elif t in ("long", "integer", "short"):
        v = f"CAST({a} % {32000 if t == 'short' else 1000000} AS {db_type(c)})"
    elif t == "char":
        v = f"substr(lower(hex({a})), 1, 1)"
    elif t == "boolean":
        v = f"{a} % 2 = 0"
    elif c["name"].lower() == PAD and spec.pads.get(table):
        return _pad_sql(h, int(spec.pads[table]))
    else:
        v = f"substr(lower(hex({h})), 1, CAST(1 + {a} % 16 AS INT))"
    return f"CASE WHEN {a} % {NULL_ONE_IN} = 0 THEN NULL ELSE {v} END"


def _key_value(c: dict, k: str) -> str:
    """A key column's value for key k (SQL), one value a key: unique when it's the first key column."""
    return {"string": f"lpad(CAST({k} AS STRING), 12, '0')", "char": f"CAST({k} AS STRING)",
            "date": f"date_add(DATE'2000-01-01', CAST({k} AS INT))",
            "timestamp": f"CAST(timestamp_micros({EPOCH_US} + {k} * 1000000) AS TIMESTAMP_NTZ)"
            }.get(c["type"], f"CAST({k} AS {db_type(c)})")


def row_sql(spec: Spec, table: str, src: str, k: str, ver: str) -> str:
    """Every column's typed value, `value AS name`, in the schema's order."""
    return ", ".join(f"{value_sql(spec, table, c, src, k, ver)} AS {_q(c['name'])}" for c in spec.tables[table])


ROWS_A_FILE = 1_000_000   # a snapshot folder's rows a file: range()'s own split is the warehouse's (many tiny files
#                          at a small SF, and listing a run's folders grows with every file in them)


def snapshot_sql(spec: Spec, table: str, i: int, path: str, fmt: str = "parquet") -> str:
    """Source i's (0-based) rows of a table at T, written as files to path (its own folder, <table>/<prefix>/), a file
    each ROWS_A_FILE rows."""
    rows = int(spec.rows[table])
    files = max(1, -(-rows // ROWS_A_FILE))
    return (f"INSERT OVERWRITE DIRECTORY {_lit(path)} USING {fmt.upper()} "
            f"SELECT {row_sql(spec, table, str(i), 'id', '0')} FROM range(0, {rows}, 1, {files})")


def snapshot_table_sql(spec: Spec, table: str, target: str) -> str:
    """Every source's rows of a table at T in one Delta table, _source first: the shared snapshot made directly (no
    files), for a test that needs the snapshot but doesn't measure its load."""
    srcs = ", ".join(_lit(p) for p in spec.sources)
    return (f"CREATE OR REPLACE TABLE {target} CLUSTER BY (_source) AS SELECT element_at(array({srcs}), "
            f"CAST(s.id + 1 AS INT)) AS _source, {row_sql(spec, table, 's.id', 'r.id', '0')} "
            f"FROM range({len(spec.sources)}) s, range({int(spec.rows[table])}) r")


NUMBERS = ("long", "integer", "short", "decimal", "double", "float")   # a NUMBER in Oracle
PAD = "pad"   # a sized shape's filler column (Spec.pads): a row's width


def _pad_sql(h: str, n: int) -> str:
    """n characters of hex from 512-bit hashes of h, one a 128 characters (hex compresses about 2x, as text does)."""
    parts = ", ".join(f"sha2(concat(CAST({h} AS STRING), '{j}'), 512)" for j in range(-(-n // 128)))
    return f"substr(concat({parts}), 1, {n})"


EVENTS = ("src INT, tbl STRING, k BIGINT, operation STRING, ver BIGINT, n BIGINT, round INT")


def round_sql(spec: Spec, rnd: int, events: str) -> list:
    """The statements that put round rnd's events, every table and source, into the events table (made if not
    there): one INSERT for the round, one a group of tables with the same counts when the tables have their own
    (Spec.changes), each group's positions after the one before's. ver: the version the row takes (its value at
    it), n: its position."""
    out = [f"CREATE TABLE IF NOT EXISTS {events} ({EVENTS}) CLUSTER BY (tbl)"]
    groups: dict = {}
    for t in spec.tables:
        groups.setdefault(tuple(spec.changes.get(t, (spec.creates, spec.snapshot_updates, spec.recent_updates))),
                          []).append(t)
    if spec.txn and not any(set(spec.txn) <= set(ts) for ts in groups.values()):
        raise ValueError(f"Spec.txn: {', '.join(spec.txn)} not one group of counts (a transaction's tables share "
                         "their positions)")
    at = 0
    for (creates, snaps, recents), tables in groups.items():
        q, n = _round_insert(spec, rnd, events, tables, creates, snaps, recents, at)
        if n:
            out.append(q)
        at += n
    return out


def _round_insert(spec: Spec, rnd: int, events: str, names: list, creates: int, snaps: int, recents: int,
                  at: int) -> tuple:
    """round_sql's INSERT of the tables `names` with these counts, its positions after `at` events: (SQL, its
    events)."""
    if creates < 0:
        raise ValueError("creates: 0 or more a round")
    ks = key_span(creates)
    base = ks * rnd
    c = max(creates, 10)   # orders: the creates first, then the rest (the default's orders: 10 on)
    recent = min(recents, max(creates - 3, 0)) if rnd >= 2 else 0
    # a round's versions: rnd * span + offset (span 10 while the offsets fit: the default's values as before)
    off = 5 + snaps + recent
    span = 10 if off <= 10 else 10 * KEY_SPAN if off <= 10 * KEY_SPAN else 10 ** len(str(off))
    # runs of (key offset past rows + base, or None: a snapshot key by hash; operation; version offset; its step;
    # order in the round; count): the j-th of a run has key + j, version + j * step, order + j
    runs = [(0, "create", 0, 0, 0, creates)]
    if creates >= 1:
        runs += [(0, "update", 1, 0, c, 1), (0, "update", 2, 0, c + 1, 1)]
    if creates >= 2:
        runs += [(1, "delete", 0, 0, c + 2, 1)]
    if creates >= 3:
        runs += [(2, "delete", 0, 0, c + 3, 1), (2, "create", 3, 0, c + 4, 1)]
    runs += [(None, "update", 4, 1, c + 10, snaps)]
    # the round before's 4th created key on (its first three were updated, deleted, deleted and created again)
    runs += [(3 - ks, "update", 5 + snaps, 1, c + 10 + snaps, recent)]
    runs = [r for r in runs if r[5] > 0]
    if not runs:
        return "", 0
    per = sum(r[5] for r in runs)   # events a table a source
    plan = _plan_sql(runs) if per > PLAN_VALUES else "VALUES " + ", ".join(
        f"({'NULL' if d is None else d + j}, {_lit(op)}, {v + j * dv}, {o + j})"
        for d, op, v, dv, o, n in runs for j in range(n)) + " AS p(d, op, v, o)"
    txn = min(spec.txn) if spec.txn else ""   # the transaction's tables order as one: their events tie
    tables = ", ".join(f"({_lit(t)}, {int(spec.rows[t])}, {_lit(txn if t in spec.txn else t)})" for t in names)
    snap = f"pmod(xxhash64({spec.seed}, t.tbl, s.id, {rnd}, p.o), greatest(t.rows, 1))"
    if spec.hot_keys and spec.hot_share:   # a share of them on the first hot_keys keys
        snap = (f"CASE WHEN pmod(xxhash64({spec.seed}, 'hot', t.tbl, s.id, {rnd}, p.o), 100) < {int(spec.hot_share)} "
                f"THEN pmod(xxhash64({spec.seed}, t.tbl, s.id, {rnd}, p.o), least(greatest(t.rows, 1), "
                f"{int(spec.hot_keys)})) ELSE {snap} END")
    keyed = sum(n for d, _, _, _, _, n in runs if d is not None)   # an empty table has no snapshot key to update
    n = len(spec.sources) * sum(per if int(spec.rows[t]) > 0 else keyed for t in names)
    first = f"{at} + " if at else ""
    return (
        f"INSERT INTO {events} SELECT s.id AS src, t.tbl, "
        f"CASE WHEN p.d IS NULL THEN {snap} "
        f"ELSE t.rows + {base} + p.d END AS k, p.op AS operation, {rnd} * {span} + p.v AS ver, "
        # a transaction's tables tie on (source, order): one position for their events there
        f"{T0} + {rnd} * {ROUND_SPAN} + ({first}dense_rank() OVER (ORDER BY t.txn, s.id, p.o)) * 4 AS n, "
        f"{rnd} AS round "
        f"FROM range({len(spec.sources)}) s, VALUES {tables} AS t(tbl, rows, txn), {plan} "
        f"WHERE p.d IS NOT NULL OR t.rows > 0"), n


def key_span(creates: int) -> int:
    """A round's new keys of a table: KEY_SPAN, or the power of 10 above creates when it has KEY_SPAN or more (the
    same every round of a run: a round's keys never reach the next one's)."""
    return KEY_SPAN if creates < KEY_SPAN else 10 ** len(str(creates))


def _plan_sql(runs: list) -> str:
    """A round's plan (_round_insert's runs) as one range() a run: (SQL AS p(d, op, v, o))."""
    parts = [f"SELECT {'CAST(NULL AS BIGINT)' if d is None else f'{d} + id'} AS d, {_lit(op)} AS op, "
             f"{v} + id * {dv} AS v, {o} + id AS o FROM range({n})" for d, op, v, dv, o, n in runs]
    return "(" + " UNION ALL ".join(parts) + ") AS p(d, op, v, o)"


def _lsn(n: str) -> str:
    """synth.position's change_lsn of a position n (SQL): vlf:block:slot, hex, 8:8:4."""
    return (f"concat(lpad(lower(hex(shiftright({n}, 48))), 8, '0'), ':', "
            f"lpad(lower(hex(shiftright({n}, 16) & 4294967295)), 8, '0'), ':', lpad(lower(hex({n} & 65535)), 4, '0'))")


def _encoded(c: dict, v: str) -> str:
    """A typed value as Debezium sends it (synth.value): a date as days, a timestamp in its precision's unit, a
    decimal as text."""
    t, p = c["type"], c.get("precision")
    if t == "date":
        return f"datediff({v}, DATE'1970-01-01')"
    if t == "timestamp":
        us = f"unix_micros(CAST({v} AS TIMESTAMP))"
        return f"{us} DIV 1000" if p is not None and int(p) <= 3 else f"{us} * 1000" if p is not None and int(p) > 6 \
            else us
    if t == "decimal":
        return f"CAST({v} AS STRING)"
    if t == "binary":
        return f"base64({v})"
    return v


def _enc(spec: Spec, c: dict, v: str) -> str:
    """_encoded, and for Spec.engine ORACLE a number as its text (a NUMBER, decimal.handling.mode=string)."""
    e = _encoded(c, v)
    return f"CAST({e} AS STRING)" if spec.engine == "ORACLE" and c["type"] in NUMBERS else e


def producer_sql(alias: str, producers: int) -> str:
    """The producer an event goes through (0..producers-1): by its source, table and key, so a key's events stay in one
    producer's order (as a partition, a task or a node keeps them)."""
    return f"pmod(xxhash64({alias}.src, {alias}.tbl, {alias}.k), {int(producers)})"


POSITIONS = ("change_lsn", "lsn", "scn", "scn_rs", "binlog", "hlc", "ts_ns")   # the kinds Spec.position takes


def _position_sql(spec: Spec, n: str) -> tuple:
    """A position n (SQL, a BIGINT) as an event of Spec.position's kind carries it: (the source struct's fields, the
    value's own fields), each a named_struct's argument list ("" none), the way cdc_log.SEQUENCES reads it back to n
    (hlc: text of n's fixed width, its logical part 0)."""
    kind = spec.position
    if kind == "change_lsn":
        return f"'change_lsn', {_lsn(n)}, 'commit_lsn', {_lsn(n)}", ""
    if kind == "lsn":
        return f"'lsn', {n}", ""
    if kind == "scn":
        return f"'scn', CAST({n} AS STRING)", ""
    if kind == "scn_rs":   # one change an SCN here: the redo address only orders within one
        return f"'scn', CAST({n} AS STRING), 'rs_id', ' 0x000001.00000001.0010 '", ""
    if kind == "binlog":   # file * 2^44 + pos * 4096 + row = n
        return (f"'file', concat('mysql-bin.', lpad(CAST(shiftright({n}, 44) AS STRING), 6, '0')), "
                f"'pos', shiftright({n}, 12) & 4294967295, 'row', {n} & 4095"), ""
    if kind == "hlc":
        return "", f"'updated', {hlc_sql(n)}"
    if kind == "ts_ns":
        return "", ""
    raise ValueError(f"Spec.position: one of {', '.join(POSITIONS)}, not {kind}")


def hlc_sql(n: str) -> str:
    """Position n (SQL) as an HLC's text, <wall>.<logical>: n's digits (one width over a run's positions), logical 0."""
    return f"concat(CAST({n} AS STRING), '.0000000000')"


# Spec.engine's source fields besides the position's (formats.DEBEZIUM_SOURCE), each SQL of {n} (the position), {pre}
# (the source's prefix, <server>.<database>.<schema>) and {table}
_NULL = "CAST(NULL AS STRING)"
# a column's default as Debezium fills a NOT NULL column a PostgreSQL delete's before image lacks (encoded)
_ZERO = {"long": "0", "integer": "0", "short": "0", "double": "0", "float": "0", "decimal": "'0'", "date": "0",
         "timestamp": "0", "boolean": "false", "binary": "''"}
_SOURCE = {
    "SQLSERVER": {"schema": True, "fields": {"sequence": _NULL, "event_serial_no": "1"}},
    "POSTGRESQL": {"schema": True, "fields": {
        "sequence": "concat('[\"', CAST({n} AS STRING), '\",\"', CAST({n} AS STRING), '\"]')", "txId": "{n}",
        "xmin": "CAST(NULL AS BIGINT)", "origin": _NULL, "origin_lsn": "CAST(NULL AS BIGINT)"}},
    "MYSQL": {"schema": False, "fields": {"sequence": _NULL, "server_id": "1", "thread": "1", "gtid": _NULL,
                                          "query": _NULL}},
    "ORACLE": {"schema": True, "fields": {
        "sequence": _NULL, "commit_scn": "CAST({n} AS STRING)", "start_scn": "CAST({n} AS STRING)",
        "row_id": "'AAAAAAAAAAAAAAAAAA'", "ssn": "0", "txId": "lpad(lower(hex({n})), 16, '0')", "txSeq": "1",
        "user_name": "upper(split_part({pre}, '.', 3))", "redo_thread": "1", "redo_sql": _NULL, "lcr_position": _NULL,
        "commit_ts_ms": "{n} DIV 1000000", "start_ts_ms": "{n} DIV 1000000"}},
}


def _source_sql(spec: Spec, table: str, pre: str, n: str) -> str:
    """An event's value.source at position n: the connector's names and its position fields (Spec.position); with
    Spec.engine, that connector's name and other fields (_SOURCE) and ts_ms/us/ns from the position (it is ts_ns)."""
    pos, _ = _position_sql(spec, n)
    if not spec.engine:
        return (f"named_struct('connector', 'sqlserver', 'name', split_part({pre}, '.', 1), 'db', split_part({pre}, "
                f"'.', 2), 'schema', split_part({pre}, '.', 3), 'table', {_lit(table)}, 'snapshot', 'false'"
                + (f", {pos}" if pos else "") + ")")
    try:
        d = _SOURCE[spec.engine]
    except KeyError:
        raise ValueError(f"Spec.engine: one of {', '.join(sorted(_SOURCE))}, not {spec.engine}") from None
    head = (f"'connector', {_lit(spec.engine.lower())}, 'version', '3.7.0.Final', 'name', split_part({pre}, '.', 1), "
            f"'db', split_part({pre}, '.', 2), "
            + (f"'schema', split_part({pre}, '.', 3), " if d["schema"] else "")
            + f"'table', {_lit(table)}, 'snapshot', 'false', 'ts_ms', {n} DIV 1000000, 'ts_us', {n} DIV 1000, "
              f"'ts_ns', {n}")
    own = {k: v.format(n=n, pre=pre, table=_lit(table)) for k, v in d["fields"].items()}
    rest = ", ".join(f"{_lit(k)}, {v}" for k, v in own.items())   # none is a position's own field (_position_sql)
    return f"named_struct({head}, {rest}" + (f", {pos}" if pos else "") + ")"


def _before(spec: Spec, table: str) -> bool:
    """Whether a table's Debezium events carry the row before: Spec.before; with Spec.engine, a keyless table's always
    (each engine's keyless setup sends it: PostgreSQL REPLICA IDENTITY FULL, SQL Server CDC, MySQL's full row image,
    Oracle's full supplemental logging: the real dtix events), so a reader finds the row an update or delete replaces."""
    return spec.before or bool(spec.engine and not spec.keys(table))


def _events_from(spec: Spec, table: str, events: str, rnd: int) -> str:
    """The events table for log_sql: with a before image (_before) each event's version before it too (pver: its
    key's event before, a snapshot key's first change 0, a created key's create none)."""
    if not _before(spec, table):
        return events
    return (f"(SELECT *, coalesce(lag(ver) OVER (PARTITION BY src, k ORDER BY n), CASE WHEN k < {int(spec.rows[table])}"
            f" THEN 0 END) AS pver FROM {events} WHERE tbl = {_lit(table)} AND round <= {int(rnd)})")


def log_select_sql(spec: Spec, table: str, events: str, rnd: int, log: str, producers: int = 1,
                   producer: int | None = None, where: str = "") -> str:
    """log_sql's rows of one table, without the INSERT: the change log's columns and _n, the position."""
    cols = spec.tables[table]
    srcs = ", ".join(_lit(p) for p in spec.sources)
    pre = f"element_at(array({srcs}), e.src + 1)"
    typed = {c["name"]: value_sql(spec, table, c, "e.src", "e.k", "e.ver") for c in cols}
    key = ", ".join(f"{_lit(c['name'])}, {_enc(spec, c, typed[c['name']])}" for c in spec.keys(table))
    after = ", ".join(f"{_lit(c['name'])}, {_enc(spec, c, typed[c['name']])}" for c in cols)
    op = "CASE e.operation WHEN 'create' THEN 'c' WHEN 'update' THEN 'u' ELSE 'd' END"
    before = ""
    if _before(spec, table):   # the row at the key's version before (none for a create)
        was = ", ".join(f"{_lit(c['name'])}, {_enc(spec, c, value_sql(spec, table, c, 'e.src', 'e.k', 'e.pver'))}"
                        for c in cols)
        before = f"'before', CASE WHEN e.operation = 'create' OR e.pver IS NULL THEN NULL ELSE named_struct({was}) END, "
        if spec.engine == "POSTGRESQL" and spec.keys(table):   # REPLICA IDENTITY DEFAULT: no before for an update;
            # a delete's the key and every other column's default (Debezium fills a missing NOT NULL column with it)
            dflt = ", ".join(f"{_lit(c['name'])}, " + (_enc(spec, c, typed[c['name']]) if c.get("primary_key")
                                                       else _ZERO.get(c["type"], "''")) for c in cols)
            before = f"'before', CASE WHEN e.operation = 'delete' THEN named_struct({dflt}) END, "
    _, own = _position_sql(spec, "e.n")
    value = (f"named_struct('after', CASE WHEN e.operation = 'delete' THEN NULL ELSE named_struct({after}) END, "
             f"{before}'op', {op}, 'source', {_source_sql(spec, table, pre, 'e.n')}, 'ts_ns', e.n"
             + (f", {own}" if own else "") + ")")
    opts = "map('ignoreNullFields', 'false')"
    by = f" AND {producer_sql('e', producers)} = {int(producer)}" if producers > 1 else ""
    part = int(producer) if producers > 1 else "NULL"
    dest = f"concat({pre}, '.', {_lit(table)})"
    keyv = (f"parse_json(to_json(named_struct({key}), {opts}))" if key or not spec.engine
            else "CAST(NULL AS VARIANT)")   # a keyless table: Debezium sends no key
    # Spec.engine: Debezium's sink's idempotency_key, the same for an event landed again (a replay)
    idem = f"sha2(concat_ws('|', {dest}, CAST(e.n AS STRING), e.operation), 256) AS idempotency_key, " \
        if spec.engine else ""
    return (f"SELECT {_lit(log)} AS target_table, {dest} AS destination, "
            f"CAST({part} AS INT) AS partition, e.operation AS operation, {idem}"
            f"{keyv} AS key, parse_json(to_json({value}, {opts})) AS value, "
            f"e.n AS _n FROM {_events_from(spec, table, events, rnd)} e WHERE e.tbl = {_lit(table)} AND e.round = {rnd}"
            f"{by}{f' AND ({where})' if where else ''}")


def log_sql(spec: Spec, table, events: str, rnd: int, log: str, producers: int = 1,
            producer: int | None = None, where: str = "") -> str:
    """Round rnd's events of a table (or a list of them: one statement, a transaction's tables), every source, into
    the change log as Debezium's Zerobus sink writes them: destination <prefix>.<table>, key, value {after, (before,)
    op, source {names, the position's fields: Spec.position}, ts_ns}; with producers > 1, only producer's events
    (producer_sql), its number in the log's partition column; where: a predicate on the events (e) besides."""
    tables = [table] if isinstance(table, str) else list(table)
    rows = " UNION ALL ".join(log_select_sql(spec, t, events, rnd, log, producers, producer, where) for t in tables)
    cols = "target_table, destination, partition, operation, " + ("idempotency_key, " if spec.engine else "") + \
        "key, value"
    return f"INSERT INTO {log} ({cols}) SELECT {cols} FROM ({rows}) ORDER BY _n"


def mark_sql(spec: Spec, table: str, rnd: int, log: str, producer: int | None, at: str = "") -> str:
    """A producer's completeness mark for a table, every source: a 'resolved' row (not a change event) at round rnd's
    last position (at: a position's SQL instead), so the producer counts as landed up to there even with no event of
    its own (cdc_log.complete_sql; an idle partition's heartbeat; an hlc log's RESOLVED, value.resolved)."""
    srcs = ", ".join(f"({_lit(p)})" for p in spec.sources)
    at = at or str(T0 + rnd * ROUND_SPAN + (ROUND_SPAN - 1))
    pos, own = _position_sql(spec, at)
    src = f"named_struct('connector', 'sqlserver', 'table', {_lit(table)}" + (f", {pos}" if pos else "") + ")"
    extra = (f", {own}" if own else "") + (f", 'resolved', {hlc_sql(at)}" if spec.position == "hlc" else "")
    part = "NULL" if producer is None else int(producer)
    return (f"INSERT INTO {log} (target_table, destination, partition, operation, key, value) "
            f"SELECT {_lit(log)}, concat(p, '.', {_lit(table)}), CAST({part} AS INT), 'resolved', NULL, "
            f"parse_json(to_json(named_struct('source', {src}, 'ts_ns', {at}{extra}))) FROM VALUES {srcs} AS s(p)")


# a gateway's ids (its schema files name each table and column by one): a table's per source, a column's shared by
# every source's copy of the table (the same column in every source, as one change line's data holds it)
GATEWAY_TABLE, GATEWAY_COLUMN = "T_synth_{src}_{t}", "C_synth_{t}_{c}"
GATEWAY_TYPES = {"long": "LONG", "integer": "INTEGER", "short": "SHORT"}   # a schema file's names (sql_type's inverse)


# Spec.engine's ids (formats.GATEWAY_ENGINE's grammar): num's numbers (a source's database, a table's object)
_ID_NUM = {"SQLSERVER": (5, 900000001), "POSTGRESQL": (16390, 16391)}
_ORACLE_CON = 137


def _md5(x: str, upper: bool = False) -> str:
    import hashlib
    h = hashlib.md5(x.encode()).hexdigest()
    return h.upper() if upper else h


def _id_grammar(spec: Spec) -> str:
    from .formats import GATEWAY_ENGINE
    return GATEWAY_ENGINE[spec.engine]["ids"] if spec.engine else ""


def gateway_table_id(spec: Spec, t: int, i: int) -> str:
    """Source i's table t's (its index in the sorted tables) id in the engine's grammar (synth's own: T_synth_<i>_<t>)."""
    g = _id_grammar(spec)
    if g == "num":
        db, obj = _ID_NUM[spec.engine]
        return f"T_synth_{db + i}_{obj + t}"
    if g == "md5":
        return f"T_{_md5(f'synth.{i}.{t}')}"
    if g == "MD5":
        return f"T_{_md5(str(i), True)}_{_ORACLE_CON}_{_md5(str(t), True)}"
    return GATEWAY_TABLE.format(src=i, t=t)


def gateway_table_id_sql(spec: Spec, t: int, i: str) -> str:
    """gateway_table_id as SQL of a source index i (SQL): the same text."""
    g = _id_grammar(spec)
    if g == "num":
        db, obj = _ID_NUM[spec.engine]
        return f"concat('T_synth_', CAST({db} + {i} AS STRING), '_{obj + t}')"
    if g == "md5":
        return f"concat('T_', md5(concat('synth.', CAST({i} AS STRING), '.{t}')))"
    if g == "MD5":
        return f"concat('T_', upper(md5(CAST({i} AS STRING))), '_{_ORACLE_CON}_{_md5(str(t), True)}')"
    return f"concat('T_synth_', CAST({i} AS STRING), '_{t}')"


def gateway_column_id(spec: Spec, t: int, c: int) -> str:
    """Table t's column c's id, every source's copy of the table the same (one change line statement a table): the
    engine's grammar (synth's own: C_synth_<t>_<c>)."""
    g = _id_grammar(spec)
    if g == "num":
        db, obj = _ID_NUM[spec.engine]
        return f"C_synth_{db}_{obj + t}_{c + 1}"
    if g == "md5":
        return "C_" + format(int(_md5(f"synth.{t}.{c}"), 16), "x")   # leading zeros dropped, as MySQL's
    if g == "MD5":
        return f"C_{_md5('synth', True)}_{_ORACLE_CON}_{_md5(str(t), True)}_{_md5(str(c), True)}"
    return GATEWAY_COLUMN.format(t=t, c=c)


def gateway_keys(spec: Spec, table: str) -> list:
    """The key columns' names a gateway's schema file lists: the table's keys; with Spec.engine, a keyless table's
    every column (its primaryKey <table>_pk: the whole row is the key)."""
    keys = [c["name"] for c in spec.keys(table)]
    return keys or ([c["name"] for c in spec.tables[table]] if spec.engine else [])


def gateway_entry(spec: Spec, table: str, i: int) -> dict:
    """Source i's table as gateway_staging.schemas() gives it: {"id", "columns": [(name, SQL type, column id)],
    "keys"} (its catalog and schema: the source's prefix, <database>.<schema>), and "capture": ct or cdc."""
    t = sorted(spec.tables).index(table)
    return {"id": gateway_table_id(spec, t, i), "keys": gateway_keys(spec, table),
            "capture": spec.capture.get(table, "cdc"),
            "columns": [(c["name"], db_type(c), gateway_column_id(spec, t, j))
                        for j, c in enumerate(spec.tables[table])]}


def gateway_schema(spec: Spec, table: str, i: int) -> tuple:
    """(its path under the gateway's root, its text): source i's table's schema file, metadata/table_schemas/<table
    id>/target_schema.0.json, as a gateway writes it (gateway_staging.parse_schema reads it back)."""
    e = gateway_entry(spec, table, i)
    catalog, schema = spec.sources[i].split(".", 1)
    cols = {c["name"]: c for c in spec.tables[table]}
    doc = {"schemas": [{"catalog": catalog, "schema": schema, "tables": [{
        "name": table, "uoid": e["id"], "objectType": "TABLE",
        "primaryKey": {**({"name": f"{table}_pk"} if spec.engine else {}), "columns": e["keys"]},
        "columns": [{"name": n, "type": GATEWAY_TYPES.get(cols[n]["type"], ty), "uoid": cid,
                     "notNull": bool(cols[n].get("primary_key"))} for n, ty, cid in e["columns"]]}]}]}
    import json
    return f"metadata/table_schemas/{e['id']}/target_schema.0.json", json.dumps(doc, indent=2)


CT = "ct"   # Spec.capture: change tracking


def gateway_cursor(n: int, engine: str = "", capture: str = "cdc") -> str:
    """A gateway's cursor.sequence of position n, as gateway_cursor_sql writes it, so text orders it: synth's own (no
    engine) and SQL Server change tracking 20 digits, else the engine's grammar (formats.GATEWAY_LINES)."""
    n = int(n)
    if not engine or (engine == "SQLSERVER" and capture == CT):
        return f"{n:020d}"
    if engine == "SQLSERVER":
        return f"~v00001-{n:020X}-{1:020d}"
    if engine == "POSTGRESQL":
        return f"{n >> 32:08X}/{n & 0xFFFFFFFF:08X}-{0:019d}"
    if engine == "MYSQL":
        return f"binlog.{n >> 44:06d}-{(n >> 12) & 0xFFFFFFFF:020d}-{n & 4095:020d}"
    if engine == "ORACLE":
        return f"v0003-{n:016x}-{0:016d}"
    raise ValueError(f"gateway_cursor: engine SQLSERVER, POSTGRESQL, MYSQL or ORACLE, not {engine}")


def _gateway_value(c: dict, v: str) -> str:
    """A typed value as a gateway's change line holds it (synth.gateway): a decimal, date or timestamp as text, a
    binary as base64, the rest as they are."""
    t = c["type"]
    if t == "timestamp":
        return f"date_format({v}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
    if t in ("decimal", "date"):
        return f"CAST({v} AS STRING)"
    if t == "binary":
        return f"base64({v})"
    return v


def net_sql(events: str, table, rnd: int | None = None, upto: int | None = None) -> str:
    """A change-tracking table's events as change tracking reports them, read once a round: each key's net change
    a round (round rnd, or rounds up to upto), its last version and position: delete when its last change is one (a
    key created and deleted within the round too); create when its first change in the round is a create (new to the
    read); else update (it was there before and after). The events table's columns (src, tbl, k, operation, ver, n,
    round). table: one, or a list of them."""
    tbl = (f"tbl = {_lit(table)}" if isinstance(table, str) else f"tbl IN ({', '.join(_lit(t) for t in table)})")
    where = tbl + (f" AND round = {int(rnd)}" if rnd is not None else "") + (
        f" AND round <= {int(upto)}" if upto is not None else "")
    return (f"SELECT src, tbl, k, CASE WHEN max_by(operation, n) = 'delete' THEN 'delete' WHEN min_by(operation, n) = "
            f"'create' THEN 'create' ELSE 'update' END AS operation, max_by(ver, n) AS ver, max(n) AS n, round "
            f"FROM {events} WHERE {where} GROUP BY src, tbl, round, k")


def gateway_line_shape(spec: Spec, table: str) -> dict | None:
    """The table's row of formats.GATEWAY_LINES (Spec.engine, and for SQL Server how the table is captured), None
    for synth's own shape."""
    if not spec.engine:
        return None
    from .formats import GATEWAY_LINES
    cap = spec.capture.get(table, "cdc") if spec.engine == "SQLSERVER" else "cdc"
    try:
        return GATEWAY_LINES[(spec.engine, cap)]
    except KeyError:
        raise ValueError(f"Spec.engine: one of {', '.join(sorted({e for e, _ in GATEWAY_LINES}))}, "
                         f"not {spec.engine}") from None


def _hex(n: str, width: int, upper: bool = True) -> str:
    h = f"lpad(lower(hex({n})), {width}, '0')"
    return f"upper({h})" if upper else h


def gateway_cursor_sql(spec: Spec, table: str, n: str) -> str:
    """A change line's cursor at position n (SQL, a BIGINT), named_struct's arguments: sequence in the engine's
    grammar (fixed width, so text orders it as n), lsn and seqNum, the timestamps (the write's time) and d. Synth's
    own: a 20-digit sequence (gateway_cursor)."""
    d = gateway_line_shape(spec, table)
    if d is None:
        return f"'sequence', lpad(CAST({n} AS STRING), 20, '0'), 'formatVersion', 0"
    lsn = seq = "CAST(NULL AS STRING)"
    if spec.engine == "SQLSERVER" and d["net"]:   # a change tracking version
        sequence, seq = f"lpad(CAST({n} AS STRING), 20, '0')", "'AAAAAAAAAAAAAA=='"
    elif spec.engine == "SQLSERVER":   # ~v<version>-<LSN>-<n>: the LSN is n, 10 bytes
        sequence = f"concat('~v00001-', {_hex(n, 20)}, '-', lpad('1', 20, '0'))"
        lsn = seq = f"base64(unhex({_hex(n, 20)}))"
    elif spec.engine == "POSTGRESQL":   # <high>/<low>-<ordinal>
        sequence = (f"concat({_hex(f'shiftright({n}, 32)', 8)}, '/', {_hex(f'({n} & 4294967295)', 8)}, '-', "
                    f"lpad('0', 19, '0'))")
    elif spec.engine == "MYSQL":   # n = file * 2^44 + pos * 4096 + row, as the binlog position kind cuts it
        sequence = (f"concat('binlog.', lpad(CAST(shiftright({n}, 44) AS STRING), 6, '0'), '-', "
                    f"lpad(CAST(shiftright({n}, 12) & 4294967295 AS STRING), 20, '0'), '-', "
                    f"lpad(CAST({n} & 4095 AS STRING), 20, '0'))")
    else:   # ORACLE: v0003-<SCN>-<seq>, the SCN n
        sequence = f"concat('v0003-', {_hex(n, 16, upper=False)}, '-', lpad('0', 16, '0'))"
        lsn, seq = f"base64(CAST(CAST({n} AS STRING) AS BINARY))", "base64(CAST('0' AS BINARY))"
    ms = "unix_millis(current_timestamp())"
    ts = f"({ms} DIV 1000) * 1000" if d["timestamp"] == "s" else ms
    return (f"'d', 172, 'formatVersion', 0, 'sequence', {sequence}, 'lsn', {lsn}, 'seqNum', {seq}, 'timestamp', {ts}, "
            f"'timestampUtc', {ts}, 'extractionTimestamp', {ms}")


def gateway_line_sql(spec: Spec, table: str, events: str, rnd: int, srcs: list) -> str:
    """Round rnd's events of a table, the sources srcs (indexes) a gateway carries, as its change lines: (n, o, line),
    each line a JSON text of table_id (uoid, catalog, schema, name), cursor (gateway_cursor_sql: the position, ordered
    as text), txnID, operation and data by column id; o orders lines at one position. Synth's own shape (no
    Spec.engine): INSERT, UPDATE, DELETE, every column (a delete's too; a NULL in it). With Spec.engine
    (formats.GATEWAY_LINES, GATEWAY_ENGINE): d codes, ids in the engine's grammar, a create as the engine writes it
    (REPLACE for SQL Server change tracking), a delete's data the key columns only where the engine sends those (a
    keyless table's delete always its row), a keyless table's update a DELETE of the row before (o 0) and an INSERT
    of the row after (o 1) at its position, schemaVersion. A change-tracking table (Spec.capture; with Spec.engine,
    only SQL Server's): each key's net change of the round (net_sql), its row at its last version; else every change
    (CDC)."""
    from .formats import GATEWAY_D
    t = sorted(spec.tables).index(table)
    d = gateway_line_shape(spec, table)
    allp = ", ".join(_lit(p) for p in spec.sources)
    pre = f"element_at(array({allp}), e.src + 1)"
    cols = list(enumerate(spec.tables[table]))
    keyless = d is not None and not spec.keys(table)

    def value(c: dict, ver: str = "e.ver") -> str:   # Oracle's gateway sends a NUMBER as its text
        v = _gateway_value(c, value_sql(spec, table, c, 'e.src', 'e.k', ver))
        return f"CAST({v} AS STRING)" if spec.engine == "ORACLE" and c["type"] in NUMBERS else v

    def data(only_keys: bool, ver: str = "e.ver") -> str:
        return ", ".join(f"{_lit(gateway_column_id(spec, t, j))}, {value(c, ver)}"
                         for j, c in cols if not only_keys or c.get("primary_key"))
    tid_d = ", 'd', 350" if d else ""
    tid = (f"named_struct('uoid', {gateway_table_id_sql(spec, t, 'e.src')}, 'catalog', split_part({pre}, '.', "
           f"1), 'schema', split_part({pre}, '.', 2), 'name', {_lit(table)}{tid_d})")
    net = spec.capture.get(table) == CT and (d is None or d["net"])
    src = f"({net_sql(events, table, rnd)})" if net else events
    create = d["create"] if d else "INSERT"
    codes = " ".join(f"WHEN {_lit(k)} THEN {v}" for k, v in GATEWAY_D.items())
    opts = "map('ignoreNullFields', 'false')"
    ids = ", ".join(_lit(gateway_column_id(spec, t, j)) for j, _ in cols)

    def line(op: str, delete: bool, ver: str = "e.ver") -> str:   # op: the operation's SQL
        only_keys = delete and d is not None and d["delete"] == "keys" and bool(spec.keys(table))
        listed = f", 'updated_columns', array({ids})" if d and d.get("updated_columns") and not delete else ""
        extra = f"'d', CASE {op} {codes} END, 'schemaVersion', 0, " if d is not None else ""
        return (f"to_json(named_struct({extra}'table_id', {tid}, 'cursor', named_struct("
                f"{gateway_cursor_sql(spec, table, 'e.n')}), 'txnID', CAST(e.n AS STRING), 'operation', {op}, "
                f"'data', named_struct({data(only_keys, ver)}){listed}), {opts})")
    op = f"CASE e.operation WHEN 'create' THEN {_lit(create)} WHEN 'update' THEN 'UPDATE' ELSE 'DELETE' END"
    text, gone = line(op, False), line(op, True)
    if gone != text:   # a delete's line is shaped apart (its keys only, no updated_columns)
        text = f"CASE WHEN e.operation = 'delete' THEN {gone} ELSE {text} END"
    where = (f"e.tbl = {_lit(table)} AND e.round = {rnd} AND e.src IN ({', '.join(str(int(i)) for i in srcs)})")
    if not keyless:
        return f"SELECT e.n AS n, 0 AS o, {text} AS line FROM {src} e WHERE {where}"
    # a keyless table: an update is the row before's DELETE and the row after's INSERT, one position
    was = (f"(SELECT *, coalesce(lag(ver) OVER (PARTITION BY src, k ORDER BY n), 0) AS pver FROM {events} "
           f"WHERE tbl = {_lit(table)} AND round <= {int(rnd)})")
    pair = (f"SELECT e.n AS n, 0 AS o, {line(_lit('DELETE'), True, 'e.pver')} AS line FROM {was} e "
            f"WHERE {where} AND e.operation = 'update' UNION ALL "
            f"SELECT e.n AS n, 1 AS o, {line(_lit('INSERT'), False)} AS line FROM {was} e "
            f"WHERE {where} AND e.operation = 'update'")
    return f"SELECT e.n AS n, 0 AS o, {text} AS line FROM {src} e WHERE {where} AND e.operation <> 'update' " \
           f"UNION ALL {pair}"


def gateway_snapshot_sql(spec: Spec, table: str, i: int, root: str, job: int, at: str = "") -> str:
    """Source i's rows of a table at T as a gateway's snapshot (formats.GATEWAY_ENGINE):
    <root>/snapshot/<table id>/<job>/ parquet, the columns by id (typed as the engine sends them: Oracle's NUMBER as
    text), __sequence (the engine's: SQL Server '', the others the cursor at T, at) and __operation INSERT."""
    from .formats import GATEWAY_ENGINE
    t = sorted(spec.tables).index(table)
    seq = GATEWAY_ENGINE[spec.engine]["snapshot_sequence"] if spec.engine else "cursor"
    cols = []
    for j, c in enumerate(spec.tables[table]):
        v = value_sql(spec, table, c, str(int(i)), "r.id", "0")
        v = f"CAST({v} AS STRING)" if spec.engine == "ORACLE" and c["type"] in NUMBERS else v
        cols.append(f"{v} AS {_q(gateway_column_id(spec, t, j))}")
    rows = int(spec.rows[table])
    path = f"{root}/snapshot/{gateway_table_id(spec, t, i)}/{int(job)}"
    return (f"INSERT OVERWRITE DIRECTORY {_lit(path)} USING PARQUET SELECT {', '.join(cols)}, "
            f"{_lit(at if seq == 'cursor' else '')} AS __sequence, 'INSERT' AS __operation "
            f"FROM range(0, {rows}, 1, {max(1, -(-rows // ROWS_A_FILE))}) r")


def gateway_token(spec: Spec, table: str, i: int, job: int, at: str = "") -> tuple:
    """(its path under the gateway's root, its text): source i's table's snapshot token,
    metadata/snapshot/table_tokens/<table id>.json, a finished snapshot as a gateway writes it."""
    import json
    from .formats import GATEWAY_ENGINE
    tid = gateway_table_id(spec, sorted(spec.tables).index(table), i)
    seq = at if (GATEWAY_ENGINE[spec.engine]["snapshot_sequence"] if spec.engine else "cursor") == "cursor" else ""
    return (f"metadata/snapshot/table_tokens/{tid}.json",
            json.dumps({"jobRequestTimestamp": int(job), "schemaVersion": 0, "startCursor": {"sequence": seq},
                        "endCursor": {"sequence": seq}, "state": "FINISHED"}, separators=(",", ":")))


def heartbeat_sql(spec: Spec, rnd: int, log: str, producer: int | None = None) -> str:
    """Round rnd's Debezium heartbeat rows (formats.DEBEZIUM_HEARTBEAT: Spec.engine's connector sends them), one a
    source's server at the round's last position: destination __debezium-heartbeat.<server>, operation change, key
    {serverName}, value {ts_ms}, its idempotency_key. "" when the engine's run recorded none."""
    from .formats import DEBEZIUM_HEARTBEAT
    if spec.engine not in DEBEZIUM_HEARTBEAT:
        return ""
    at = T0 + rnd * ROUND_SPAN + (ROUND_SPAN - 1)
    srcs = ", ".join(f"({_lit(x)})" for x in dict.fromkeys(p.split('.', 1)[0] for p in spec.sources))
    part = "NULL" if producer is None else int(producer)
    return (f"INSERT INTO {log} (target_table, destination, partition, operation, idempotency_key, key, value) "
            f"SELECT {_lit(log)}, concat('__debezium-heartbeat.', s), CAST({part} AS INT), 'change', "
            f"sha2(concat_ws('|', '__debezium-heartbeat', s, '{at}'), 256), "
            f"parse_json(to_json(named_struct('serverName', s))), "
            f"parse_json(to_json(named_struct('ts_ms', {at} DIV 1000000))) FROM VALUES {srcs} AS h(s)")


GATEWAY_TABLES_A_FILE = 15   # a change file's tables (one statement): a gateway's files mix its tables, as a real one's


def gateway_sql(spec: Spec, tables: list, events: str, rnd: int, srcs: list, root: str) -> str:
    """Round rnd's change file of a gateway carrying the sources srcs, for these tables: their change lines
    (gateway_line_sql) in position order, as JSON lines (text), in <root>/cdc/r<round>-<the first table's index>/."""
    first = min(sorted(spec.tables).index(t) for t in tables)
    lines = " UNION ALL ".join(gateway_line_sql(spec, t, events, rnd, srcs) for t in tables)
    return (f"INSERT OVERWRITE DIRECTORY {_lit(f'{root}/cdc/r{rnd:06d}-{first:04d}')} USING TEXT "
            f"SELECT line FROM ({lines}) ORDER BY n, o")


def expected_sql(spec: Spec, table: str, events: str, upto) -> str:
    """Every source's rows of a table after round upto (an int; or a predicate on the events, alias e: the events a
    reader holds, Landing.complete_sql), _source first: each snapshot key at its last version (none: 0), each created
    key at its last, a key whose last event is a delete left out."""
    srcs = ", ".join(_lit(p) for p in spec.sources)
    held = f"e.round <= {int(upto)}" if isinstance(upto, int) else upto
    last = (f"SELECT src, k, max_by(operation, n) AS op, max_by(ver, n) AS ver FROM {events} e "
            f"WHERE tbl = {_lit(table)} AND {held} GROUP BY src, k")
    keys = (f"SELECT s.id AS src, r.id AS k FROM range({len(spec.sources)}) s, range({int(spec.rows[table])}) r "
            f"UNION SELECT src, k FROM {events} e WHERE tbl = {_lit(table)} AND {held}")
    return (f"SELECT element_at(array({srcs}), CAST(a.src + 1 AS INT)) AS _source, "
            f"{row_sql(spec, table, 'a.src', 'a.k', 'coalesce(l.ver, 0)')} "
            f"FROM ({keys}) a LEFT JOIN ({last}) l ON l.src = a.src AND l.k = a.k "
            f"WHERE coalesce(l.op, 'create') <> 'delete'")
