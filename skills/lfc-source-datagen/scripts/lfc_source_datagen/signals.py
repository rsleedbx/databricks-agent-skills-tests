"""lfc_source_datagen.signals: a model's signals as its schema's signals: block says (statschema schemas/<model>.yaml),
on lfc_source_datagen.sources.build. Each signal is a SQL step (tpc/<sql>) with its parameters as psql variables, its
parameters added to <table>'s comment as lfc:signal=<JSON> after the fill's tags (lfc:rows, lfc:n, lfc:by, which a
later fill of the table still reads), and a summary query that reads them back. No model's data is in Python: a new
signal is a SQL file and a YAML block; one signal per table.

    from lfc_source_contract.jdbc import dbapi
    from lfc_source_datagen.signals import model_sources
    connect = lambda: dbapi(spark, "orders_jdbc", read_connection="orders_pg", database="orders")
    rows = model_sources(connect, "tpcc", {"local": (1, "3,0,2,5,2,1,2,12,3,2")}, login="lfc_cdc")

A source's numbers are its signals' parameters in the block's order, one signal's comma-separated, signals joined by
'/' and either one empty for none (TPC-DS: <returns>/<ship>). Per signal, the block gives:
  table            the table whose comment keeps the signal's name and parameters
  sql              its step, a file in tpc/ (psql variables: the parameters; a query used twice is written once as
                   "-- fragment <name>" ... "-- end" and used as {{<name>}}). Rerun on the same rows, it changes none.
  parameters       the numbers' names, in order; at_least_1: those that must be 1 or more
  summary          one row about a source: {s} is its schema, :<parameter> a parameter's value
  summary_columns  the row's names
  rebuilds         tables the step rebuilds from others (an append leaves them to it)

  lfc-sources --model <model> [--lakebase P | --host H --password-file F ...] <database> <name>:<sf>[:<numbers>] ...
"""
from __future__ import annotations

import decimal
import functools
import re
import time

from lfc_source_contract.jdbc import ident, literal

from statschema.signals import TAG, _formulas, check, comment, parameters, spec, split  # the model's readers

from .sources import _fill, _planner, build, check_name, parse, psql_vars, read_sql, statements


def rule_sql(sig: dict) -> str:
    """A signal's rule (the schema's signals: block) as its SQL step, psql variables (:<parameter>) left in. Nothing
    here names a model, table or column: the rule says them all.

      table      the table whose rows the rule marks (signals: table)
      rule:
        formulas   names for expressions over the table's columns, used as {name}
        row        the row's scramble, a whole number that is the same on every rerun: row % 1000 decides the mark
        per_mille  the base rate, and causes: [{when: <predicate>, add: <per mille>}], each added when it holds
        marked     {column: expression} for a marked row; unmarked: {column: expression} for the others
        totals     [{table, column, key, sum, by}]: a parent's column set to the sum of the marked table's `sum` over
                   its rows (by = key), so balances stay the sum of their history
    Each statement updates only the rows whose value changes, so a rerun changes nothing."""
    r, t = sig["rule"], sig["table"]
    f = r.get("formulas") or {}
    x = lambda e: _formulas(str(e), f)   # noqa: E731
    row = f"({x(r['row'])})"
    rate = " + ".join([f"({x(r['per_mille'])})"] +
                      [f"CASE WHEN ({x(c['when'])}) THEN ({x(c['add'])}) ELSE 0 END" for c in r.get("causes") or []])
    marked, unmarked = r["marked"], r.get("unmarked") or {}
    cols = list(dict.fromkeys(list(marked) + list(unmarked)))
    v = {c: ident(f"v_{c}") for c in cols}
    val = [f"CASE WHEN {row} % 1000 < {rate} THEN ({x(marked.get(c, c))}) ELSE ({x(unmarked.get(c, c))}) END AS {v[c]}"
           for c in cols]
    out = [f"WITH v AS (SELECT ctid AS rid, {', '.join(val)} FROM {ident(t)})\n"
           f"UPDATE {ident(t)} x SET {', '.join(f'{ident(c)} = v.{v[c]}' for c in cols)} FROM v WHERE x.ctid = v.rid "
           f"AND (" + " OR ".join(f"x.{ident(c)} IS DISTINCT FROM v.{v[c]}" for c in cols) + ");"]
    for g in r.get("totals") or []:
        p, k, c = ident(g["table"]), ident(g["key"]), ident(g["column"])
        out.append(f"WITH s AS (SELECT p.{k} AS id, COALESCE(SUM(h.{ident(g['sum'])}), 0) AS v FROM {p} p "
                   f"LEFT JOIN {ident(t)} h ON h.{ident(g['by'])} = p.{k} GROUP BY 1)\n"
                   f"UPDATE {p} p SET {c} = s.v FROM s WHERE p.{k} = s.id AND p.{c} IS DISTINCT FROM s.v;")
    return "\n".join(out) + "\n"


def tag(table: str, text: str) -> str:
    """The statement that puts lfc:signal=<text> last in the table's comment, keeping the fill's tags before it (and
    replacing an earlier lfc:signal, so a rerun leaves one). Run with search_path at the source's copy."""
    t, q = literal(table), literal(ident(table))   # to_regclass reads a quoted name as is (TPC-DI's DimAccount)
    return ("DO $sig$ BEGIN EXECUTE format('COMMENT ON TABLE %I IS %L', " + t + ", concat_ws(' ', NULLIF(regexp_replace("
            "COALESCE(obj_description(to_regclass(" + q + "), 'pg_class'), ''), ' *lfc:signal=.*$', ''), ''), "
            + literal(TAG + text) + ")); END $sig$")


FRAGMENT = re.compile(r"^-- fragment (\w+)\n(.*?)^-- end\n", re.M | re.S)


def expand(text: str) -> str:
    """A SQL file's fragments ("-- fragment <name>" ... "-- end") put in for each {{<name>}}, and taken out."""
    parts = dict(FRAGMENT.findall(text))
    text = FRAGMENT.sub("", text)
    for _ in range(10):
        new = re.sub(r"\{\{(\w+)\}\}", lambda m: parts[m.group(1)].rstrip("\n") if m.group(1) in parts else m.group(0), text)
        if new == text:
            break
        text = new
    if re.search(r"\{\{\w+\}\}", text):
        raise ValueError("a {{fragment}} that the SQL file doesn't define")
    return text


def steps(model: str, name: str, extra: str) -> list[str]:
    """build()'s steps: each signal the source has, in the block's order (deterministic), then its comment."""
    sigs = {s["name"]: s for s in spec(model)}
    out = []
    for sig, nums in split(model, extra).items():
        text = rule_sql(sigs[sig]) if sigs[sig].get("rule") else expand(read_sql(sigs[sig]["sql"]))
        out += statements(psql_vars(text, dict(zip(sigs[sig]["parameters"], nums.split(",")))))
        out.append(tag(sigs[sig]["table"], comment(model, sig, nums)))
    return out


def _number(x):
    if isinstance(x, decimal.Decimal):
        return float(x)
    return x


def summary(model: str, cur, name: str) -> dict:
    """Each signal's summary_columns: its summary row when the source has the signal (its table's comment), else none."""
    s = ident(name)
    out = {}
    for sig in spec(model):
        cols = sig.get("summary_columns") or []
        cur.execute(f"SELECT obj_description({literal(s + '.' + ident(sig['table']))}::regclass, 'pg_class')")
        params = parameters((cur.fetchall() or [[None]])[0][0], sig["name"])
        if params is None or not sig.get("summary"):
            out |= dict.fromkeys(cols)
            continue
        cur.execute(psql_vars(sig["summary"].replace("{s}", s), params))
        row = cur.fetchall()[0]
        if len(row) != len(cols):
            raise ValueError(f"{model} {sig['name']}: summary gave {len(row)} values for {len(cols)} summary_columns")
        out |= {c: _number(v) for c, v in zip(cols, row)}
    return out


def model_sources(connect, model: str, sources, login: str | None = None, publication: str | None = None,
                  sessions: int = 4, log=print, fill: bool = True) -> list[dict]:
    """The model's sources with their signals (the module's docstring); see sources.build (fill=False: empty
    tables, no signals and no summary)."""
    srcs = parse(sources)
    if not fill:
        return build(connect, model, srcs, login, publication, sessions, log=log, fill=False)
    check(model, srcs)
    return build(connect, model, srcs, login, publication, sessions, *bound(model)[1:3], log=log)


def bound(model: str):
    """(check, steps, summary) for sources.run and build, with the model fixed; the model's own steps when it has
    signals, else (None, None, None)."""
    if not spec(model):
        return None, None, None
    return (functools.partial(check, model), functools.partial(steps, model), functools.partial(summary, model))


def reapply(cur, model: str, name: str, log=print) -> dict[str, list[int]]:
    """Each signal the source has (its table's comment), run again with its own parameters on the rows there now:
    {signal: rows each statement changed}. The steps change only rows whose values differ, so on unchanged rows every
    count is 0 (the last statement, the comment, counts none). A count is None where the connection doesn't report one
    (a UC JDBC connection's writes run as Spark's sessionInitStatement, which returns no count)."""
    return reapply_many(cur, model, [name], log)[name]


def reapply_many(cur, model: str, names, log=print, per_trip: int = 50, done=None) -> dict[str, dict[str, list]]:
    """reapply() for many sources at once: their signals' comments in one read, then per `per_trip` sources one
    execute of their steps (each source's after its own SET search_path; on PostgreSQL one transaction), so a batch
    over hundreds of LOBs is a few round trips, not a few per LOB. {source: {signal: rows each statement changed}}:
    the counts from each statement's own result where the cursor gives them (psycopg's nextset), else None for the
    statements that change rows. done(sources) runs after each part."""
    sigs = spec(model)
    names = list(names)
    out = {x: {} for x in names}
    if not sigs:
        return out
    pairs = " OR ".join(f"(n.nspname = {literal(x)} AND c.relname = {literal(sig['table'])})"
                        for x in names for sig in sigs)
    cur.execute("SELECT n.nspname, c.relname, obj_description(c.oid, 'pg_class') FROM pg_class c "
                f"JOIN pg_namespace n ON n.oid = c.relnamespace WHERE {pairs}")
    text = {(r[0], r[1]): r[2] for r in cur.fetchall()}
    for k in range(0, len(names), per_trip):
        part, run = names[k:k + per_trip], []   # run: (source, signal or None, statement)
        for x in part:
            run.append((x, None, f"SET search_path = {ident(x)}"))
            for sig in sigs:
                params = parameters(text.get((x, sig["table"])), sig["name"])
                if params is None:
                    continue
                nums = ",".join(str(params[q]) for q in sig["parameters"])
                extra = "/".join(nums if y["name"] == sig["name"] else "" for y in sigs)
                run += [(x, sig["name"], st) for st in steps(model, x, extra)]
                out[x][sig["name"]] = []
        if len(run) > len(part):
            cur.execute(f"/* lfc signals, {len(part)} sources */\n" + ";\n".join(st for _, _, st in run))
            for (x, sig, st), rc in zip(run, _counts(cur, len(run))):
                if sig is not None:
                    out[x][sig].append((None if rc is None or rc < 0 else rc) if _dml(st) else 0)
        for x in part:
            for sig, c in out[x].items():
                log(f"signals: {x}: {sig} re-applied, rows changed per statement {c}")
        if done:
            done(part)
    return out


def _counts(cur, n: int) -> list:
    """Each statement's row count from one execute of n statements: psycopg gives a result per statement (nextset);
    a cursor without results per statement (a UC JDBC connection) gives none."""
    if not hasattr(cur, "nextset"):
        return [None] * n
    got = [getattr(cur, "rowcount", -1)]
    while len(got) < n and cur.nextset():
        got.append(getattr(cur, "rowcount", -1))
    return got + [None] * (n - len(got))


DML = ("INSERT", "UPDATE", "DELETE", "MERGE", "WITH")


def _dml(statement: str) -> bool:
    """A statement that changes rows and reports how many; DO, DDL, ANALYZE, SET change none (-1 on psycopg too)."""
    return statement.lstrip().split(None, 1)[0].upper() in DML if statement.strip() else False


def changed_rows(changed: dict[str, list]) -> int | None:
    """The rows reapply's statements changed; None when a statement that changes rows gave no count (a UC JDBC
    connection)."""
    n = [c for v in changed.values() for c in v]
    return None if None in n else sum(n)


def append(connect, model: str, names, grow: float, sessions: int = 4, log=print) -> list[dict]:
    """Grow each existing source by `grow` scale factors (python/fill.py --mode append --grow: each table its rows per
    scale factor times grow, so the tables keep their ratios; a fixed-size table gets none), then re-apply its signals
    (reapply), so the new rows follow them too. grow 0: only re-apply. One summary row per source."""
    out = []
    for name in names:
        check_name(name, "source")
        con = connect()
        cur = con.cursor()
        cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (name,))
        if not cur.fetchall():
            raise ValueError(f"source {name} doesn't exist: build it first")
        if grow > 0:
            log(f"signals: {name}: growing by {grow:g} scale factors")
            rebuilt = sorted({tb for s in spec(model) for tb in s.get("rebuilds") or []})   # the signals rebuild these
            _fill(connect, name, sessions, ("--mode", "append", "--grow", repr(float(grow)), "--skip", ",".join(rebuilt)))
        out.append({"source": name, "changed": changed_rows(reapply(cur, model, name, log))} | summary(model, cur, name))
        con.close()
    return out


def batch(connect, model: str, names, rows: int, quiet: list[str] = (), log=print, per_trip: int = 50) -> list[dict]:
    """One batch of changes per source: `rows` new rows in every table of the model but the `quiet` ones (its
    dimensions: the caller decides them, by the one rule lfc_medallion.split_tables applies to the schema YAML's
    roles), by python/fill.py's append_many (one catalog read, each level's INSERTs for `per_trip` sources in one
    execute), continuing each table's row numbers by its generation rules, then its signals re-applied (reapply_many:
    their totals, the parents' sums), so a batch over hundreds of LOBs is a few round trips. A rerun, or a retried
    task, appends another batch: the data stays consistent (the signal covers every row, the totals are recomputed),
    the rows are more than asked. Works on any DB-API connection connect() returns: psycopg, or a UC JDBC connection
    (lfc_source_contract.jdbc.dbapi). `at`: when the source's part committed, where its latency starts."""
    names = list(names)
    for name in names:
        check_name(name, "source")
    _planner("fill").append_many("postgres", names, int(rows), connect, skip=quiet, per_trip=per_trip)
    con = connect()
    at = {}
    changed = reapply_many(con.cursor(), model, names, log, per_trip,
                           done=lambda part: at.update(dict.fromkeys(part, time.time())))
    con.close()
    return [{"source": x, "rows": int(rows), "changed": changed_rows(changed[x]), "at": at[x]} for x in names]
