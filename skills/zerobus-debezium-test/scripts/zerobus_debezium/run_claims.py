"""run_claims: the checks a run makes and reports: each table's silver against its source by checksum (and the rows
where they differ), the gold view, the history check and the drift rows, then the report of the claims."""

from __future__ import annotations

import hashlib
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-change-source"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from zerobus_debezium import engines, harness_run, settings  # noqa: E402

# --- the checks ------------------------------------------------------------------------------------------------------
def rows_src(v: harness_run.Vm, t: str) -> list[str]:
    return harness_run.sorted_lines("\n".join(v.src(v.msql("select", t, "--side", "source", schema=v.file(f"schema-{v.i}.yaml")))
                                  .splitlines()[1:]))


def rows_dbx(v: harness_run.Vm, t: str, frm: str | None = None, where: str = "") -> list[str]:
    w = f"_source = '{v.destp[v.i]}'" + (f" AND {where}" if where else "")
    return harness_run.sorted_lines(v.qtsv(v.msql("select", t, "--side", "databricks", "--prefix", v.T, "--from", frm or t,
                                      "--where", w, schema=v.file(f"schema-{v.i}.yaml"))))


def differ(a: list, b: list) -> str:
    sa, sb = set(a), set(b)
    return (", ".join(f"< {x}" for x in a if x not in sb) + ", " + ", ".join(f"> {x}" for x in b if x not in sa))\
        .replace("\t", ",")[:300]


@tracing.traced(lambda v, name, *a: f"check {name}")
def each(v: harness_run.Vm, name: str, what: str, fn, *args) -> None:
    """The comparison on every source; one claim: PASS when every source's rows equal (a query that fails: FAIL)."""
    got = []
    for db in v.dbs:
        v.use(db.i)
        try:
            ok, r = fn(v, *args)
        except (RuntimeError, OSError) as x:
            ok, r = False, f"the check's query failed: {str(x)[:300]}"
        if not ok:
            v.use(1)
            v.claim(name, False, f"{db.database}: {r}")
            return
        got.append(f"{db.database} {r}")
    v.use(1)
    v.claim(name, True, f"{what}: {', '.join(got)}")


def cmp_rows(v: harness_run.Vm, t: str, frm: str | None = None, where: str = "") -> tuple[bool, str]:
    a, b = rows_src(v, t), rows_dbx(v, t, frm, where)
    return (True, f"{len(a)} rows") if a == b else (False, differ(a, b))


# lfc_medallion.checksum's form a source's rows are digested in (its RENDER), by engine; an engine not here, or a table
# with a time of day (silver keeps it as text), is compared row by row (cmp_rows)
DIGEST = {"sqlserver": "sqlserver", "postgres": "postgres", "cockroachdb": "postgres", "yugabytedb": "postgres"}
DIGEST_CHUNK = 50   # tables a UNION ALL query
DIGEST_WAITS = (30, 120)   # seconds before digests() is tried again: a warehouse's Unity Catalog call has failed for a
# minute (504, DEADLINE_EXCEEDED)
ROW_BY_ROW_MOST = 200   # (table, source) pairs a failed digests() is checked row by row for; past it, each table's

INCREMENTAL = ("sqlserver",)   # engines whose source digests the rounds keep up to date from the rows they change


def digest_spec(v: harness_run.Vm, t: str, cols: list) -> list:
    """Table t's columns (canonical) as lfc_medallion.checksum takes them, each text column with its declared length
    (the model's, which made the table, else its own): SQL Server casts it to varchar(length), not varchar(max). The
    model's first, so a table renders the same from the model's columns (the baseline at T) and the fetched ones."""
    from lfc_medallion import checksum
    lengths = {c["name"]: c["length"] for c in cols if c.get("length")}
    lengths.update({c["name"]: c["length"] for x in v.model_tables if x["name"] == t for c in x["columns"]
                    if c.get("length")})
    return checksum.from_databricks({c["name"]: harness_run.db_type(c) for c in cols}, lengths)


def rendering(v: harness_run.Vm, spec: list) -> str:
    """A short name for a table's row text on the source: a baseline holds only for the rendering it was read with."""
    from lfc_medallion import checksum
    return hashlib.md5(checksum.row_text(spec, DIGEST[v.s.engine]).encode()).hexdigest()[:12]


def src_digest_sql(v: harness_run.Vm, specs: dict, where: dict | None = None) -> str:
    """One UNION ALL on a source: each table's rows and digest, where[t] its WHERE (all its rows without one)."""
    from lfc_medallion import checksum
    q = harness_run.QUOTE.get(v.s.engine, '"')
    open_, close = ("[", "]") if v.s.engine == "sqlserver" else (q, q)
    return " UNION ALL ".join(checksum.query(s, DIGEST[v.s.engine], f"{open_}{t}{close}", where=(where or {}).get(t, ""),
                                             label=t) for t, s in specs.items()) + ";\n"


def src_digest_rows(text: str) -> dict:
    """{table: (rows, digest)} from src_digest_sql's output through a source's client."""
    out = {}
    for line in text.splitlines()[1:]:
        x = line.split("\t")
        if len(x) == 3 and x[1].strip().isdigit():
            out[x[0]] = (int(x[1]), int(x[2] or 0))
    return out


def touched_digests(v: harness_run.Vm, db, specs: dict, where: dict) -> dict:
    """{table: (rows, digest)} of the rows each table's WHERE holds on source db, DIGEST_CHUNK tables a query."""
    out, names = {}, list(where)
    for k in range(0, len(names), DIGEST_CHUNK):
        part = {t: specs[t] for t in names[k:k + DIGEST_CHUNK]}
        out.update(src_digest_rows(v.src_on(db, src_digest_sql(v, part, where), srcq=True)))
    return out


def source_digests(v: harness_run.Vm, specs: dict, known: bool = True) -> dict:
    """{(table, destination prefix): (rows, digest)} of every table in specs on every source now: from the baseline
    the rounds kept (v.src_base) where it holds for the table's rendering on every source (known), else read, one
    UNION ALL a DIGEST_CHUNK of tables on each source, the sources at once; what's read becomes the baseline
    (INCREMENTAL engines)."""
    sig = {t: rendering(v, s) for t, s in specs.items()}
    out, read, other = {}, [], 0
    v.src_used = getattr(v, "src_used", set())   # digests resets it once a check
    for t in specs:
        got = [v.src_base.get((t, v.destp[db.i])) for db in v.dbs]
        if known and v.s.engine in INCREMENTAL and all(g and g[0] == sig[t] for g in got):
            out.update({(t, v.destp[db.i]): g[1] for db, g in zip(v.dbs, got)})
            v.src_used |= {(t, v.destp[db.i]) for db in v.dbs}
            continue
        read.append(t)
        other += known and any(g and g[0] != sig[t] for g in got)
    for k in range(0, len(read), DIGEST_CHUNK):
        part = {t: specs[t] for t in read[k:k + DIGEST_CHUNK]}
        sql = src_digest_sql(v, part)
        for db, text in zip(v.dbs, harness_run.on_sources(v, lambda db, q=sql: v.src_on(db, q, srcq=True))):   # the sources at once
            for t, d in src_digest_rows(text).items():
                if t in part:
                    out[(t, v.destp[db.i])] = d
                    if v.s.engine in INCREMENTAL:
                        v.src_base[(t, v.destp[db.i])] = (sig[t], d)
    if known and v.s.engine in INCREMENTAL:
        v.log(f"source digests: {len(specs) - len(read)} of {len(specs)} table(s) from the baseline the rounds kept, "
              f"{len(read)} read" + (f" ({other} with a baseline of another rendering)" if other else ""))
    return out


def digests(v: harness_run.Vm, tables: list) -> dict:
    """{(table, destination prefix): ((rows, digest) at the source, (rows, digest) in silver)} for every table of every
    source, by lfc_medallion.checksum (COUNT(*) and the sum of each row's MD5 digest, the same on both engines): on
    Databricks a UNION ALL over the run's n:1 views, each grouped by _source; at the sources source_digests (the
    baseline the rounds kept where it holds, else read). Only tables DIGEST can render (no time of day column)."""
    from lfc_medallion import checksum
    cols = {t["name"]: t["columns"] for t in harness_run.schema_tables(v)}
    spec = {t: digest_spec(v, t, cols[t]) for t in tables}
    v.src_used = set()   # the pairs this check took from the baseline (recheck's), over every chunk
    out: dict = {}
    for k in range(0, len(tables), DIGEST_CHUNK):
        part = tables[k:k + DIGEST_CHUNK]
        dbx = " UNION ALL ".join(f"SELECT '{t}' AS tbl, g, n_rows, digest FROM ("
                                 f"{checksum.query(spec[t], 'databricks', f'{v.T}.`{t}`', by='_source')})" for t in part)
        for r in v.q(dbx):
            out.setdefault((r[0], r[1]), [None, (int(r[2]), int(r[3] or 0))])
        for k, got in harness_run.sources_of(v).digests(v, spec, part, checksum).items():
            out.setdefault(k, [None, (0, 0)])[0] = got
    return {k: (a, b) for k, (a, b) in out.items()}


def vm_digests(v: harness_run.Vm, spec: dict, tables: list, checksum) -> dict:
    """digests' source side on the VM's sources: {(table, prefix): (rows, digest)} of tables, by source_digests (the
    baseline the rounds kept where it holds, else read on each source, the sources at once)."""
    return source_digests(v, {t: spec[t] for t in tables})


def source_check(v: harness_run.Vm) -> None:
    """Once at the end, outside the rounds: the baseline the rounds kept by their changed rows (v.src_base) against
    every source table read in full (claim source-digest); a change to a source the rounds didn't make shows here,
    not in a round's check."""
    wrong = getattr(v, "src_wrong", {})   # {pair: what}: kept digests a round's check found wrong (recheck)
    if not getattr(v, "src_kept", False) and not wrong:
        return
    cols = {t["name"]: t["columns"] for t in harness_run.schema_tables(v)}
    kept = dict(v.src_base)
    specs = {t: digest_spec(v, t, cols[t]) for t in sorted({t for t, _ in kept}) if t in cols}
    try:
        now = source_digests(v, specs, known=False)
    except (RuntimeError, OSError, ValueError) as x:
        v.claim("source-digest", False, f"the full read of the sources failed: {(str(x) or type(x).__name__)[:300]}")
        return
    sig = {t: rendering(v, s) for t, s in specs.items()}
    checked = [(k, b[1]) for k, b in kept.items() if k[0] in sig and b[0] == sig[k[0]] and k not in wrong]
    bad = [*wrong.values()] + [f"{t} {p}: kept {d}, read {now.get((t, p))}" for (t, p), d in checked
                               if now.get((t, p)) != d]
    v.claim("source-digest", not bad, f"the source digests the rounds kept by their changed rows equal every source "
                                      f"read in full: {len(checked)} table-source pairs" if not bad else
            f"{len(bad)} of {len(checked) + len(wrong)} table-source pairs differ: " + "; ".join(bad[:5]))


def same_all(v: harness_run.Vm, rnd, tables: list | None = None) -> None:
    """Every table's silver against the source (same()'s claims, silver-<table>-<round>): by digests() where it can,
    a table whose rows and digest match on every source passing at once, one that doesn't by bisection (offending),
    a table digests can't take row by row (same). digests failing is tried again (DIGEST_WAITS); still failing, its
    tables go row by row while that's ROW_BY_ROW_MOST (table, source) pairs at most, else each one's claim fails."""
    tables = list(v.tables if tables is None else tables)
    times = {t["name"] for t in harness_run.schema_tables(v) if any(c.get("type") in harness_run.TIMES for c in t["columns"])}
    fast = [t for t in tables if v.s.engine in DIGEST and t not in times and t not in getattr(v, "left_out", ())
            and t not in getattr(v, "appended", ())]
    got: dict = {}
    if fast:
        why, tries = None, 1 + len(DIGEST_WAITS)   # why: None once digests() answered
        for k, wait in enumerate((0, *DIGEST_WAITS)):
            time.sleep(wait)
            try:
                got, why = digests(v, fast), None
                break
            except (RuntimeError, OSError, ValueError) as x:
                why = (str(x) or type(x).__name__)[:300]
                v.log(f"digests, try {k + 1} of {tries}: {why}")
        if why is not None and len(fast) * len(v.dbs) <= ROW_BY_ROW_MOST:
            v.log("digests: row by row instead")
            got, fast = {}, []
        elif why is not None:
            for t in fast:
                v.claim(f"silver-{t}-{rnd}", False, f"not checked: digests failed {tries} times ({why}); row by row "
                                                   f"over {len(v.dbs)} source(s) is past ROW_BY_ROW_MOST")
            tables, got, fast = [t for t in tables if t not in fast], {}, []
    recheck(v, got, fast)
    for t in tables:
        pairs = [got.get((t, v.destp[db.i])) for db in v.dbs]
        if t not in fast:
            same(v, t, rnd)
        elif all(p and p[0] == p[1] for p in pairs):
            v.claim(f"silver-{t}-{rnd}", True, f"silver {t} equals the source (rows and MD5 digest sum): "
                                               + ", ".join(f"{db.database} {p[0][0]} rows" for db, p in zip(v.dbs, pairs)))
        else:   # the first source that differs: its offending rows by bisection
            db = next(db for db, p in zip(v.dbs, pairs) if not (p and p[0] == p[1]))
            v.claim(f"silver-{t}-{rnd}", False, f"{db.database}.{db.schema}: {offending(v, db, t)}")


def recheck(v: harness_run.Vm, got: dict, fast: list) -> None:
    """The tables whose silver differs from a source digest taken from the baseline (source_digests' v.src_used): the
    table read again in full on every source (got updated), so a mismatch is the data's, not the baseline's; each
    kept digest the read disagrees with goes in v.src_wrong (source_check fails on it). A failed read leaves the
    baseline as it was."""
    used = getattr(v, "src_used", set())
    tables = sorted({k[0] for k in got if k[0] in fast and got[k][0] != got[k][1] and k in used})
    if not tables or v.s.engine not in INCREMENTAL:
        return
    try:
        cols = {t["name"]: t["columns"] for t in harness_run.schema_tables(v)}
        specs = {t: digest_spec(v, t, cols[t]) for t in tables if t in cols}
    except Exception as x:  # noqa: BLE001 -- the baseline as it is; the bisection after meets the same schema
        v.log(f"the sources of {len(tables)} differing table(s) not read again: {str(x)[:200]}")
        return
    kept = {k: v.src_base.pop(k) for k in [k for k in v.src_base if k[0] in specs]}
    try:
        now = source_digests(v, specs)
    except Exception as x:  # noqa: BLE001 -- the baseline goes back as it was; the check goes on with it
        v.src_base.update(kept)
        v.log(f"the sources of {len(specs)} differing table(s) not read again: {str(x)[:200]}")
        return
    v.src_base.update({k: b for k, b in kept.items() if k not in now})   # a pair the read had no row for: as it was
    wrong = getattr(v, "src_wrong", {})
    for k, (_, d) in kept.items():
        if k in now and now[k] != d:
            wrong[k] = f"{k[0]} {k[1]}: kept {d}, read {now[k]}"
    v.src_wrong = wrong
    for k in got:
        if k[0] in tables and k in now:
            got[k] = (now[k], got[k][1])
    v.log(f"{len(tables)} table(s) differed on a kept source digest, read again on every source: "
          f"{sum(1 for k in got if k[0] in tables and got[k][0] == got[k][1])} pair(s) equal now")


def offending(v: harness_run.Vm, db, t: str) -> str:
    """Which rows of table t differ between source db and its silver (lfc_medallion.checksum.diff: bisection by the
    key's MD5 prefix, then the few buckets' rows), said in a line: keys missing from silver, extra, changed."""
    from lfc_medallion import checksum
    cols = {x["name"]: x["columns"] for x in harness_run.schema_tables(v)}[t]
    spec = digest_spec(v, t, cols)
    keyed = [c["name"] for c in cols if c.get("primary_key")]
    keys = [c for c in spec if c["name"] in keyed] or spec   # keyless: the whole row is its key
    where = harness_run.sources_of(v)
    try:
        with where.reading(v, db):
            d = checksum.diff(spec, keys, where.diff_side(v, db, t),
                              ("databricks", f"{v.T}.`{t}`", f"_source = '{v.destp[db.i]}'", v.q))
    except (RuntimeError, OSError, ValueError) as x:
        return f"the digests differ; the bisection's query failed: {str(x)[:300]}"
    c = d.get("counts") or {}
    return (f"rows and digest differ: {c.get('missing', 0)} missing from silver {d['missing'][:5]}, "
            f"{c.get('extra', 0)} extra {d['extra'][:5]}, {c.get('changed', 0)} changed {d['changed'][:5]} "
            f"(bisection: {len(d['buckets'])} bucket(s) at depth {d['depth']}, {d['queries']} queries"
            f"{'; more rows differ than one read holds: only changed keys are sure' if d.get('truncated') else ''})")


def same(v: harness_run.Vm, t: str, rnd) -> None:
    if t in getattr(v, "left_out", ()):   # --observe: keyless, built when the plan is pinned
        v.observe(f"silver-{t}-{rnd}", "observing: a keyless table has no silver until the plan is pinned")
        return
    if t in getattr(v, "appended", ()):   # --plan's append: the rows as inserted, which an update or delete since leaves behind
        for db in v.dbs:
            v.use(db.i)
            ok, r = cmp_rows(v, t)
            v.observe(f"silver-{t}-{rnd}", f"{db.database}: appended ({'equals the source' if ok else 'differs'}): "
                                           f"{r}")
        v.use(1)
        return
    each(v, f"silver-{t}-{rnd}", f"silver {t} equals the source", cmp_rows, t)


def same_hist(v: harness_run.Vm, t: str, rnd) -> None:
    if t in harness_run.hist_tables(v):
        each(v, f"history-current-{t}-{rnd}", f"the current versions in {t}{v.hs} equal the source", cmp_rows, t,
             f"{t}{v.hs}", "__END_AT IS NULL")


@tracing.traced(lambda v, rnd, **k: f"gold-source-{rnd}")
def gold(v: harness_run.Vm, rnd, observe: bool = False) -> None:
    """Gold's check for round rnd: the gold query on each source now; the MV is compared once its refresh (started by
    run_silver) ends, at the next settle(), so the refresh runs while the checks and the next round's changes do.
    observe: its refresh's incrementalization recorded too."""
    if not v.gold:
        return
    if getattr(v, "left_out", None):   # --observe: no refresh this round (run_silver)
        v.observe(f"gold-{rnd}", f"observing: {', '.join(sorted(v.left_out))} (keyless) have no silver until the "
                                 "plan is pinned, so gold waits for it")
        return
    a = []
    for db, text in zip(v.dbs, harness_run.on_sources(v, lambda db: v.src_on(db, v.gold_q + ";", srcq=True))):
        a += [x if v.s.nsrc == 1 else f"{v.destp[db.i]}\t{x}" for x in text.splitlines()[1:]]
    v.pending = {**(v.pending or {}), "rnd": rnd, "want": harness_run.sorted_lines(harness_run.by_value("\n".join(a))), "observe": observe}
    if "future" not in v.pending:   # no refresh running (silver failed): the MV as it is
        settle(v)


@tracing.traced("gold-check")
def settle(v: harness_run.Vm) -> None:
    """The pending gold check: its refresh waited for, then the MV against the source's rows read by gold(); the
    round's times recorded (timing-<rnd>: silver, the refresh, and how long the run waited for it)."""
    p, v.pending = v.pending, None
    if not p:
        return
    t0, refresh_s, err = time.time(), None, ""
    if "future" in p:
        try:
            refresh_s = p["future"].result()
        except Exception as x:  # noqa: BLE001 -- the gold claim says what failed
            err = str(x)[:300]
    waited = time.time() - t0
    if "rnd" not in p:   # a refresh no check reads (a round cut short): waited for, so silver isn't changed under it
        return
    rnd = p["rnd"]
    if err:
        v.claim(f"gold-{rnd}", False, f"{v.gold} refresh failed: {err}")
        return
    try:
        b = harness_run.sorted_lines(harness_run.by_value(v.qtsv(f"SELECT * FROM {v.T}.{v.gold}")))
    except (RuntimeError, OSError) as x:
        v.claim(f"gold-{rnd}", False, f"{v.gold} not read: {str(x)[:300]}")
        return
    a = p["want"]
    v.claim(f"gold-{rnd}", a == b, f"{v.gold} equals the query on the source(s): {len(a)} rows" if a == b else
            f"source vs gold: {differ(a, b)}")
    if p.get("observe"):
        try:
            r = " ".join(map(str, v.q(harness_run.REFRESH_SQL.format(gold=f"{v.T}.{v.gold}"))[0]))
        except (RuntimeError, OSError, IndexError) as x:
            r = str(x)[:200]
        v.observe(f"gold-refresh-{rnd}", f"update {rnd}: {r}")
    if refresh_s is not None:
        v.observe(f"timing-{rnd}", f"silver {p.get('silver_s', '?')}s, gold refresh {refresh_s:.0f}s in the "
                                   f"background, waited {waited:.0f}s for it")


@tracing.traced()
def feeds(v: harness_run.Vm) -> None:
    """Each source's own history: CockroachDB's changefeed from T with each row's commit time (`updated`), for
    FEED_SECONDS; PostgreSQL's audit table (zerobus_debezium.audit's triggers) in the changefeed's form, as the shell
    reads it: table, key, \\x hex of {"after": row, "updated": its order}; SQL Server's the same as JSON text."""
    for db in v.dbs:
        if v.s.engine == "sqlserver":   # as JSON text, NVARCHAR(4000): sqlcmd shows 256 characters of a MAX value
            v.write(f"feed-{db.i}.tsv", v.r.sql(
                "SELECT tbl, '', CAST(CONCAT('{\"after\":', COALESCE(row_data, 'null'), ',\"updated\":\"', seq, "
                f"'\"}}') AS NVARCHAR(4000)) FROM {db.schema}.audit ORDER BY seq;\n", db.database, db.schema))
            continue
        if v.s.engine in ("informix", "oracle", "db2"):   # lfc_audit, as JSON text, on its thread too
            v.write(f"feed-{db.i}.tsv", v.r.sql(   # (Oracle: SQL*Plus takes a statement a line, so it ends one)
                "SELECT tbl, '', '{\"after\":' || NVL(row_data, 'null') || ',\"updated\":\"' || seq || '\"}' FROM "
                "lfc_audit ORDER BY seq;" + ("\n" if v.s.engine == "oracle" else ""), db.database, db.schema))
            continue
        if v.s.engine == "mysql":   # the audit table as JSON text, raw: -B would double a backslash
            v.write(f"feed-{db.i}.tsv", v.r.vm(   # (JSON's \\"); JSON text holds no tab or newline. v.r: a thread
                "set -o pipefail; " + v.r.client(db.database).replace(" -B ", " -B -r ", 1),
                "SELECT tbl, '', CONCAT('{\"after\":', COALESCE(row_data, 'null'), ',\"updated\":\"', seq, '\"}') "
                "FROM audit ORDER BY seq;"))
            continue
        if v.s.engine != "cockroachdb":   # on a thread of its own: v.r.sql, the current source (v.use) left alone
            v.write(f"feed-{db.i}.tsv", v.r.sql(
                "SELECT tbl, '', '\\x' || encode(convert_to(jsonb_build_object('after', row_data, 'updated', "
                f"seq::TEXT)::TEXT, 'UTF8'), 'hex') FROM {db.schema}.audit ORDER BY seq;", db.database, db.schema))
            continue
        tables = ", ".join(f'{db.database}."{t}"' for t in v.tables)
        out = v.go(f"timeout {v.s.feed_seconds} {v.P} exec -i {v.n.source} cockroach sql --insecure --format=tsv "
                   f"2>/dev/null; true", f"EXPERIMENTAL CHANGEFEED FOR {tables} WITH updated, cursor = '{db.t_hlc}';\n")
        v.write(f"feed-{db.i}.tsv", out)


def cmp_hist(v: harness_run.Vm, t: str, ht: str) -> tuple[bool, str]:
    if v.s.engine == "cockroachdb":
        sel = v.msql("select", t, "--side", "source", schema=v.file(f"schema-{v.i}.yaml"))
        v.write(f"snap-{v.i}-{t}.tsv", v.src(sel.replace(" ORDER BY ", f" AS OF SYSTEM TIME '{v.db.t_hlc}' ORDER BY ", 1)))
    else:   # read at T (make_source)
        v.write(f"snap-{v.i}-{t}.tsv", v.read(f"snapT-{v.i}-{t}.tsv"))
    v.write(f"hist-{v.i}-{ht}.tsv", v.qtsv(v.msql("select", t, "--side", "databricks", "--prefix", v.T, "--from", ht,
                                                  "--where", f"_source = '{v.destp[v.i]}'", "--order", "__START_AT",
                                                  schema=v.file(f"schema-{v.i}.yaml"))))
    p = v.py(os.path.basename(v.check), v.file(f"schema-{v.i}.tsv"), t, v.file(f"snap-{v.i}-{t}.tsv"),
             v.file(f"feed-{v.i}.tsv"), v.file(f"hist-{v.i}-{ht}.tsv"), check=False)
    return p.returncode == 0, (p.stdout + p.stderr).strip()


# a replay snapshot (read after T) holds a key changed since T at its later value; without before images (--no-before)
# that key's version at T is in neither the read nor the log, so its history starts later
REPLAY_HISTORY = ("a replay snapshot without before images: a key changed between T and the read has no version at T "
                  "in history (the read holds its later value), a known limit")


def history(v: harness_run.Vm, t: str) -> None:
    if t not in harness_run.hist_tables(v):
        return
    name, what = f"history-{t}{v.hs}", "every version equals the source's changefeed (expected, in silver, keys that differ)"
    if v.s.snap not in settings.REPLAY_SNAPS or v.s.before:   # with before images each key's version at T is the row
        # before its first change (MERGE's history; AUTO CDC's from the read as of T, lfc_log_silver silver.at_snapshot)
        each(v, name, what, cmp_hist, t, f"{t}{v.hs}")   # its first change after T (lfc_log_silver history)
        return
    for db in v.dbs:   # observed, not claimed: the versions at T can differ by the limit; history-current-* is claimed
        v.use(db.i)
        try:
            ok, r = cmp_hist(v, t, f"{t}{v.hs}")
        except (RuntimeError, OSError) as x:
            ok, r = False, f"the check's query failed: {str(x)[:300]}"
        v.observe(name, f"{db.database}: {'equal' if ok else 'differs'} ({REPLAY_HISTORY}): {r}")
    v.use(1)


def drift_rows(v: harness_run.Vm, t: str, i: int) -> list[str]:
    try:
        return [r[0] for r in v.q(f"SELECT CONCAT(kind, ':', col) FROM {harness_run.silver_of(v, i, t)}.schema_drift WHERE tbl = '{t}' "
                                  f"AND _source = '{v.destp[i]}' ORDER BY 1")]
    except (RuntimeError, OSError):
        return []


def report(v: harness_run.Vm) -> str:
    s = v.s
    lab = harness_run.LABEL[s.engine]
    feed = ("CockroachDB connector, sinkless changefeed" if s.engine == "cockroachdb" else
            "Informix connector, the CDC API (with the Informix JDBC and change-stream jars)" if s.engine == "informix"
            else "MySQL connector, the binlog (row format, full row images, GTIDs)" if s.engine == "mysql"
            else "SQL Server connector, CDC change tables (SQL Server Agent's capture job)" if s.engine == "sqlserver"
            else "Oracle connector, LogMiner (online catalog), every column logged" if s.engine == "oracle"
            else "Db2 connector, ASN capture (SQL Replication), a schema a source in LFCDB" if s.engine == "db2"
            else "PostgreSQL connector, pgoutput, a YugabyteDB slot a source, every table REPLICA IDENTITY FULL, "
                 f"pg_current_wal_lsn() from schema {engines.YB_SHIM}" if s.engine == "yugabytedb"
            else f"PostgreSQL connector, pgoutput, a slot a source"
                 f"{', every table REPLICA IDENTITY FULL' if s.before else ''}")
    lines = [f"# zerobus_debezium.vm run {v.n.epoch} ({lab})", "",
             f"- Date (UTC): {time.strftime('%Y-%m-%d', time.gmtime())}",
             f"- Source: {lab} {v.version}, image {s.src_image}",
             f"- Sources: {s.nsrc} database(s) on the one host, merged by silver; bronze shared; schema drift: "
             f"{s.on_drift}",
             (f"- Model: {s.app}, installed by itself (mautic-source's setup.py), {len(v.model_tables)} tables, "
              f"{s.app_rounds} rounds of its traffic; plan: {s.plan}" if s.app else
              f"- Model: {s.model} at SF {s.sf}, filled by lfc-source-datagen's fill.py; gold: {v.gold or 'none'}"),
             f"- Debezium: {s.dbz_image}, {feed}"
             + (f"; {s.dbz_shards} servers a source (the tables of crc32(name) % {s.dbz_shards})"
                if s.dbz_shards > 1 else ""),
             "- Silver: lfc_log_silver FlowThrough rounds, "
             + ("AUTO CDC in a serverless pipeline a schema (SCD type 1 and 2), drift recorded on the SQL warehouse"
                if s.silver == "pipeline" else
                f"by placement {os.path.basename(s.placement or '')}: AUTO CDC in a pipeline a schema for its pipeline "
                f"groups ({' '.join(t for t in v.tables if harness_run.piped(v, t)) or 'none'}), MERGE on the SQL warehouse for "
                "the rest, own bronze cdc_log_<table> for its own groups" if s.silver == "composite" else
                "MERGE on the SQL warehouse")
             + (" (--silver-by group: one table and history a table group, keyed by _source, in the run's schema)"
                if s.silver_by == "group" else " (a schema a source"
                + (f", split over {s.pipes} by crc32(name) % {s.pipes}, each its own step at once" if s.split else "")
                + ", views with _source in the run's schema)") + (
                 "; none (--phase 1: bronze only)" if s.phase == 1 else
                 "; no changes (--rounds 0): every table at T, then a round with nothing new" if s.rounds == "0" else
                 "; rounds 1 and 2 (--phase 2: no gold)" if s.phase == 2 else
                 "; round 5 ends with a checkpoint and a trim of the log" if s.rounds == "5" and
                 s.silver != "pipeline" else
                 f"; {s.rounds} rounds"),
             "", f"Created in Databricks ({'kept, --keep' if s.keep else 'removed at the end of the run'}):",
             *v.links, "", "| Claim | Result | Observation |", "|---|---|---|", *v.results]
    return "\n".join(lines) + "\n"
