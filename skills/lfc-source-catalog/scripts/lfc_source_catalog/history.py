"""history: introspection on demand, kept over time (docs/design-intelligent.md, "The steps", step 1). A person asks for
a run from the dashboard by adding a row to introspection_request; a job with a table update trigger on it runs
run_pending(), which introspects each source asked for and appends the run. Nothing is overwritten:

  introspection_request  a row a request: n, source (its connection), engine, database, src_schema, by, at, note,
                         service (Oracle: the PDB)
  introspection_runs     a row a run: run (the request's n), source, at, status, error, tables, changes (what differs
                         from that source's previous run), schema_json and stats_json (the documents classify reads)
  introspection_schema   a row a column a run: run, source, tbl, ordinal, col, type, native_type, not_null, pk
  introspection_stats    a row a table a run: run, source, tbl, row_count, data_size_bytes

    from lfc_source_catalog import history
    for q in history.ddl("`c`.`s`"): session.sql(q)
    history.run_pending(session, "`c`.`s`")            # what the job runs
    schema, stats = history.latest(session, "`c`.`s`", "lfcddemo-azurevm-pg")
"""
from __future__ import annotations

import json

REQUEST, RUNS, SCHEMA, STATS = "introspection_request", "introspection_runs", "introspection_schema", "introspection_stats"


def _lit(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


# introspection_runs' columns and comments (what the dashboard's Introspection page shows, and Genie reads)
RUNS_COLUMNS = (("run", "INT"), ("source", "STRING"), ("at", "TIMESTAMP"), ("status", "STRING"), ("error", "STRING"),
                ("tables", "INT"), ("changes", "STRING"), ("schema_json", "STRING"), ("stats_json", "STRING"))
RUNS_COMMENT = ("lfc_source_catalog: one row per introspection of a source (a read of its catalog, never its rows), "
                "appended, never updated: its documents and what changed since the source's previous run.")
RUNS_COMMENTS = {
    "run": "The run's number: the introspection_request.n it carries out (numbered per source).",
    "source": "The source: its Unity Catalog connection's name.",
    "at": "When the run was recorded (after the introspection).",
    "status": "ok, or failed (error says why).",
    "error": "Why it failed: the error's type and message (its first 500 characters); NULL when ok.",
    "tables": "How many tables the introspection found; NULL when it failed.",
    "changes": "JSON array of text: what differs from the source's previous ok run (a table or column added or "
               "dropped, a column's type or key changed, a table's rows changed by more than half); [] for a first "
               "run, a failed one, or no change.",
    "schema_json": "The schema document as JSON: each table's columns with their types, its keys and row count; NULL "
                   "when it failed.",
    "stats_json": "The stats document as JSON: each table's and column's statistics (rows, bytes, null fraction, "
                  "distinct values); NULL when it failed.",
}


def ddl(schema: str) -> list:
    """CREATE TABLE IF NOT EXISTS for the four tables in `schema` (a quoted catalog.schema)."""
    runs = ", ".join(f"{c} {t} COMMENT '" + RUNS_COMMENTS[c].replace("'", "''") + "'" for c, t in RUNS_COLUMNS)
    return [f"CREATE TABLE IF NOT EXISTS {schema}.{REQUEST} (n INT, source STRING, engine STRING, database STRING, "
            "src_schema STRING, `by` STRING, at TIMESTAMP, note STRING, service STRING) "
            "TBLPROPERTIES (delta.enableChangeDataFeed = true) "
            "COMMENT 'lfc_source_catalog: add a row (n + 1, the source) to run an introspection'",
            f"CREATE TABLE IF NOT EXISTS {schema}.{RUNS} ({runs}) COMMENT '" + RUNS_COMMENT.replace("'", "''") + "'",
            f"CREATE TABLE IF NOT EXISTS {schema}.{SCHEMA} (run INT, source STRING, tbl STRING, ordinal INT, col STRING, "
            "type STRING, native_type STRING, not_null BOOLEAN, pk BOOLEAN) COMMENT 'lfc_source_catalog: columns, by run'",
            f"CREATE TABLE IF NOT EXISTS {schema}.{STATS} (run INT, source STRING, tbl STRING, row_count BIGINT, "
            "data_size_bytes BIGINT) COMMENT 'lfc_source_catalog: rows and bytes, by run'"]


def rows(schema_doc: dict, stats_doc: dict) -> tuple:
    """(column rows, table rows) for introspection_schema and introspection_stats, without run and source."""
    cols = [{"tbl": t["name"], "ordinal": i + 1, "col": c["name"], "type": c.get("type"),
             "native_type": c.get("native_type"), "not_null": bool(c.get("not_null")), "pk": bool(c.get("primary_key"))}
            for t in schema_doc.get("tables") or [] for i, c in enumerate(t["columns"])]
    stats = [{"tbl": t["name"], "row_count": t.get("row_count"), "data_size_bytes": t.get("data_size_bytes")}
             for t in stats_doc.get("tables") or []]
    return cols, stats


def changes(old: tuple | None, new: tuple, grew: float = 0.5) -> list:
    """What differs between two runs' (schema, stats): tables and columns added or dropped, a column's type or key
    changed, a table's rows changed by more than `grew` (a fraction). [] when nothing did, or for a first run."""
    if old is None:
        return []
    out = []
    o = {t["name"]: t for t in old[0].get("tables") or []}
    n = {t["name"]: t for t in new[0].get("tables") or []}
    out += [f"table added: {t}" for t in sorted(set(n) - set(o))] + [f"table dropped: {t}" for t in sorted(set(o) - set(n))]
    for t in sorted(set(o) & set(n)):
        oc = {c["name"]: c for c in o[t]["columns"]}
        nc = {c["name"]: c for c in n[t]["columns"]}
        out += [f"{t}: column added: {c}" for c in nc if c not in oc] + [f"{t}: column dropped: {c}" for c in oc if c not in nc]
        for c in [c for c in nc if c in oc]:
            a, b = oc[c], nc[c]
            if (a.get("native_type"), a.get("type")) != (b.get("native_type"), b.get("type")):
                out.append(f"{t}.{c}: type {a.get('native_type') or a.get('type')} -> {b.get('native_type') or b.get('type')}")
            if bool(a.get("primary_key")) != bool(b.get("primary_key")):
                out.append(f"{t}.{c}: {'now' if b.get('primary_key') else 'no longer'} in the primary key")
    os_ = {t["name"]: t.get("row_count") or 0 for t in old[1].get("tables") or []}
    for t in new[1].get("tables") or []:
        a, b = os_.get(t["name"]), t.get("row_count") or 0
        if a is not None and max(a, b) and abs(b - a) / max(a, 1) > grew:
            out.append(f"{t['name']}: rows {a:,} -> {b:,}")
    return out


def pending(requests: list, runs: list) -> list:
    """The requests with no run yet (a run's number is its request's n), oldest first."""
    done = {(r["source"], int(r["run"])) for r in runs}
    ok = [r for r in requests if r.get("n") is not None and r.get("source")]   # a half-filled row: not a request
    return sorted((r for r in ok if (r["source"], int(r["n"])) not in done), key=lambda r: int(r["n"]))


def _dicts(rs) -> list:
    return [r.asDict() if hasattr(r, "asDict") else dict(r) for r in rs]


def latest(session, schema: str, source: str, run: int | None = None) -> tuple | None:
    """(schema, stats) of a source's latest successful run (or of `run`); None when it has none."""
    where = f"source = {_lit(source)} AND status = 'ok'" + (f" AND run = {int(run)}" if run is not None else "")
    got = _dicts(session.sql(f"SELECT schema_json, stats_json FROM {schema}.{RUNS} WHERE {where} "
                             "ORDER BY run DESC LIMIT 1").collect())
    return (json.loads(got[0]["schema_json"]), json.loads(got[0]["stats_json"])) if got else None


def latest_each(session, schema: str, sources) -> dict:
    """{source: (run, (schema, stats))}: each source's latest successful run and its documents, in one query, whatever
    the number of sources; a source with none is left out. A schema document the same as an earlier source's (its md5)
    is sent and parsed once: tenants' catalogs are mostly alike. The documents are read only, so they're shared."""
    names = sorted(set(sources))
    if not names:
        return {}
    q = (f"SELECT source, run, h, IF(ROW_NUMBER() OVER (PARTITION BY h ORDER BY source) = 1, schema_json, NULL) AS "
         f"schema_json, stats_json FROM (SELECT source, run, schema_json, stats_json, md5(schema_json) AS h FROM "
         f"{schema}.{RUNS} WHERE status = 'ok' AND source IN ({', '.join(_lit(s) for s in names)}) "
         "QUALIFY ROW_NUMBER() OVER (PARTITION BY source ORDER BY run DESC) = 1)")
    rows = sorted(_dicts(session.sql(q).collect()), key=lambda r: r["schema_json"] is None)   # each h's text first
    docs, out = {}, {}
    for r in rows:
        if r["schema_json"] is not None:
            docs[r["h"]] = json.loads(r["schema_json"])
        out[r["source"]] = (int(r["run"]), (docs[r["h"]], json.loads(r["stats_json"])))
    return out


def record(session, schema: str, req: dict, docs: tuple | None, error: str | None = None) -> dict:
    """A run appended: its row in introspection_runs (with what changed since the source's previous run), its columns
    and its tables. Returns the run's row (without the documents)."""
    run, src = int(req["n"]), req["source"]
    prev = latest(session, schema, src)
    ch = changes(prev, docs) if docs else []
    row = {"run": run, "source": src, "status": "ok" if docs else "failed", "error": error,
           "tables": len(docs[0].get("tables") or []) if docs else None, "changes": ch}
    vals = [run, src, None, row["status"], error, row["tables"], json.dumps(ch),
            json.dumps(docs[0]) if docs else None, json.dumps(docs[1]) if docs else None]
    session.sql(f"INSERT INTO {schema}.{RUNS} VALUES ({', '.join('current_timestamp()' if i == 2 else _lit(v) for i, v in enumerate(vals))})").collect()
    if docs:
        cols, stats = rows(*docs)
        for table, rs, keys in ((SCHEMA, cols, ("tbl", "ordinal", "col", "type", "native_type", "not_null", "pk")),
                                (STATS, stats, ("tbl", "row_count", "data_size_bytes"))):
            for i in range(0, len(rs), 500):
                chunk = rs[i:i + 500]
                if chunk:
                    session.sql(f"INSERT INTO {schema}.{table} VALUES " + ", ".join(
                        "(" + ", ".join([str(run), _lit(src)] + [_lit(r[k]) for k in keys]) + ")" for r in chunk)).collect()
    return row


def ensure(session, schema: str, ddls: list) -> list:
    """Run only the CREATE TABLE IF NOT EXISTS statements (ddl(), and other boxes' ddl lists) whose table `schema`
    doesn't have yet: one SHOW TABLES instead of a statement a table each run (about 2 s each through a session). The
    names created."""
    import re
    have = {r[1].lower() for r in session.sql(f"SHOW TABLES IN {schema}").collect()}
    made = []
    for d in ddls:
        m = re.match(r"\s*CREATE TABLE IF NOT EXISTS\s+" + re.escape(schema) + r"\.`?([A-Za-z0-9_]+)`?", d)
        if m and m.group(1).lower() in have:
            continue
        session.sql(d).collect()
        if m:
            made.append(m.group(1))
    return made


def per_source(items: list, fn, workers: int = 8) -> list:
    """fn(item) for each item, the items of one source (item["source"]) in their order, sources at once (a source's
    work is mostly waiting on it: a JDBC connection's first query, a gateway's start). The results in the items'
    order."""
    from concurrent.futures import ThreadPoolExecutor
    by: dict = {}
    for i, it in enumerate(items):
        by.setdefault(it["source"], []).append((i, it))
    out: list = [None] * len(items)

    def one(group):
        for i, it in group:
            out[i] = fn(it)
    with ThreadPoolExecutor(max(1, min(workers, len(by) or 1))) as pool:
        list(pool.map(one, by.values()))
    return out


def run_pending(session, schema: str, introspect=None, via: str = "jdbc", connection_for=None) -> list:
    """Every pending request run and recorded (a failure is a run too, with its error). introspect: the function
    that reads a source (lfc_source_catalog.introspect.introspect; another for a test). connection_for(source) -> the
    connection to read through (via jdbc: the source's UC JDBC connection; default the source itself), the runs still
    recorded under the source. The runs' rows."""
    if introspect is None:
        from .introspect import introspect
    reqs = _dicts(session.sql(f"SELECT * FROM {schema}.{REQUEST}").collect())
    runs = _dicts(session.sql(f"SELECT run, source FROM {schema}.{RUNS}").collect())
    def one(r):
        try:
            conn = connection_for(r["source"]) if connection_for else r["source"]
            docs = introspect(session, conn, r["engine"], r.get("database"), r.get("src_schema") or "public",
                              r.get("service"), via=via)   # service: Oracle's PDB
            return record(session, schema, r, docs)
        except Exception as e:  # noqa: BLE001  the run is recorded as failed, with why
            return record(session, schema, r, None, f"{type(e).__name__}: {str(e)[:500]}")
    return per_source(list(pending(reqs, runs)), one)
