"""source_changes: a run's changes made on its sources round by round (model-sql.py's or synthetic), their
manifests and the expected events they produce; the source's setup (make_source) and its schema changes (ALTERs)."""

from __future__ import annotations

import base64
import io
import json
import os
import sys
import tarfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import land, tracing  # noqa: E402
from lfc_change_source.cdc_log import log_version  # noqa: E402
from lfc_log_silver.history import SUFFIX as HIST_SUFFIX  # noqa: E402
from zerobus_debezium import (
    audit,
    engines,
    harness_run,
    run_claims,
    settings,
    source,
    source_master,
    synth_source,
    vm_app,
)  # noqa: E402

@tracing.traced()
def make_source(v: harness_run.Vm) -> None:
    s, n = v.s, v.n
    if s.app:   # the app makes the tables and rows
        return vm_app.make_source(v)
    shaped, expected, ddl_text, ddl_run = source.model_ddl(v.model_yaml, s.sf, s.engine, s.empty)
    v.write("shaped.yaml", shaped)
    try:
        src = source.start(v.go, s, n, ddl_run, v.model_yaml, log=v.log)
    except source.Failed as x:
        raise harness_run.Stop(str(x)) from None
    v.dbs, v.tables, v.version = src.dbs, src.tables, src.version
    for d, job in src.capture_job.items():   # what the rounds' capture runs on, read on the primary before round 1
        v.observe("capture-job", f"{d}: {job}" + (f" (--capture-job {s.capture_job})" if s.capture_job else ""))
    if src.cloned:   # the master's read-backs: its data is the same as when they were read
        master_files(v, src)
    filled, nt = [], len(v.model_tables)

    def label(db, c) -> str:
        return f"{db.database}.{db.schema if s.one_database else ''}".rstrip(".") + ": " + (
            " ".join(f"{t}={k}" for t, k in c) if nt <= 20 else f"{nt} tables, {sum(k for _, k in c)} rows")

    def read_back(db) -> tuple[list, str]:
        """A build's source db: its rows counted, then its key maxima (new keys come after them) and its rows at T
        (the history check's); (counts, what's wrong with them, "" when nothing)."""
        c = harness_run.counts(v, db)
        v.write(f"counts-{db.i}.tsv", "".join(f"{t}\t{k}\n" for t, k in c))
        if len(c) != nt:
            return c, f"{db.database}: rows counted in {len(c)} of {nt} tables"
        if s.empty and any(k for _, k in c) or not s.empty and not all(k for _, k in c):
            return c, f"{db.database}: " + " ".join(f"{t}={k}" for t, k in c)
        v.write(f"state-{db.i}.tsv", v.src_on(db, v.msql("state", db=db)))
        if s.engine != "cockroachdb":   # its rows at T for the history check, now: it can't read as of T later
            model = {x["name"].upper(): x["name"] for x in v.model_tables}   # Oracle's: the model's, folded
            for t in v.tables:
                v.write(f"snapT-{db.i}-{t}.tsv", v.src_on(db, v.msql("select", model.get(t.upper(), t), "--side",
                                                                     "source", db=db)))
        return c, ""
    built = [] if src.cloned else harness_run.on_sources(v, read_back)   # every source's at once, SOURCE_AT_ONCE at a time
    for k, db in enumerate(v.dbs):
        if src.cloned:
            c = [(x.split("\t")[0], int(x.split("\t")[1])) for x in v.read(f"counts-{db.i}.tsv").splitlines() if x]
        else:
            c, bad = built[k]
            if bad:
                v.claim("model-fill", False, bad)
                raise harness_run.Stop("model-fill", 1)
        filled.append(label(db, c))
    v.use(1)
    digests_at_t(v, src.cloned)
    if src.master and not src.cloned:   # a build: the read-backs into the master, then master.json (it's done)
        master_save(v, src)
    how = (f"cloned from source master {s.source_master}" if src.cloned else
           f"shape.py, ddl.py, {'no rows' if s.empty else 'fill.py'}")
    v.claim("model-fill", True, f"{s.model} at SF {s.sf} ({how}), "
                                f"{s.nsrc} {'schemas of one database' if s.one_database else 'database(s)'}: "
                                f"{'; '.join(filled)}")
    v.nodedup = next((t for t in v.tables if t.upper() == v.nodedup.upper()), v.nodedup)   # as the source names it
    v.hs = HIST_SUFFIX   # silver's SCD type 2 tables and the run's views over them


def digests_at_t(v: harness_run.Vm, cloned: bool) -> None:
    """INCREMENTAL engines: each source table's digest at T (digest-<i>.tsv: table, rendering, rows, digest), the
    baseline the rounds keep up to date (v.src_base): a clone's from its master's read-backs when it has them, else read
    now, before round 1 and outside the rounds (a build's goes into the master). Over the model's columns: a table
    whose fetched schema renders otherwise is read in full at its first check."""
    if v.s.engine not in run_claims.INCREMENTAL:
        return
    t0, files = time.time(), [f"digest-{db.i}.tsv" for db in v.dbs]
    if cloned and all(os.path.exists(v.file(f)) for f in files):
        for db, f in zip(v.dbs, files):
            for x in (line.split("\t") for line in v.read(f).splitlines() if line):
                v.src_base[(x[0], v.destp[db.i])] = (x[1], (int(x[2]), int(x[3])))
        v.log(f"source digests at T: from the master ({len(v.src_base)} table-source pairs)")
        return
    specs = {t["name"]: run_claims.digest_spec(v, t["name"], t["columns"]) for t in v.model_tables
             if t["name"] in v.tables and not any(c.get("type") in harness_run.TIMES for c in t["columns"])}
    try:
        run_claims.source_digests(v, specs, known=False)
    except Exception as x:  # noqa: BLE001 -- the baseline is a shortcut: without it the checks read in full
        v.src_base.clear()
        v.log(f"source digests at T failed, the checks read every source in full: {str(x)[:300]}")
        return
    for db, f in zip(v.dbs, files):
        p = v.destp[db.i]
        v.write(f, "".join(f"{t}\t{b[0]}\t{b[1][0]}\t{b[1][1]}\n" for (t, q), b in sorted(v.src_base.items())
                           if q == p))
    v.log(f"source digests at T: {len(specs)} table(s) x {len(v.dbs)} source(s) read in {int(time.time() - t0)}s")


def master_files(v: harness_run.Vm, src) -> None:
    """--source-master, cloned: the master's read-backs (counts-, state-, snapT-, digest-<i>) into the run's work
    folder."""
    raw = v.go(source_master.read_files(src.master))
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(raw)), mode="r") as tar:
        for m in tar.getmembers():
            name = os.path.basename(m.name)
            if m.isfile() and source_master.FILES.match(name):
                v.write(name, tar.extractfile(m).read().decode())


def master_save(v: harness_run.Vm, src) -> None:
    """--source-master, built: the read-backs into the master's files/, then master.json, which marks it done."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name in sorted(os.listdir(v.w)):
            if source_master.FILES.match(name):
                tar.add(v.file(name), arcname=name)
    v.go(source_master.save_files(src.master), base64.b64encode(buf.getvalue()).decode())
    cmd, text = source_master.save_meta(src.master, src.meta)
    v.go(cmd, text)
    v.observe("source-master", f"built {v.s.source_master} ({src.master['master']}): each node's data, the passwords, "
                               "the read-backs; a run with --source-master " + v.s.source_master + " clones it")


def short(v: harness_run.Vm, part: str) -> str:
    """The destinations and operations with fewer events than every source's manifest expects ("" when none)."""
    h, want = harness_run.have(v), []
    for i in range(1, v.s.nsrc + 1):
        for t, ops in harness_run.manifest(v, part, i)["expect"].items():
            want += [(f"{v.destp[i]}.{t}", op, k) for op, k in ops.items() if k > 0]
    if not want:
        return f"no expected events read from the manifests m{part}-*.json; "
    return "".join(f"{d} {o} {h.get((d, o), 0)} of {k}; " for d, o, k in want if h.get((d, o), 0) < k)


def expect(v: harness_run.Vm, part: str) -> str:
    """"ok <seconds>" once every expected event is in the log, or the shortfalls after the changes' wait
    (settings.changes_wait)."""
    t0, wait = time.time(), settings.changes_wait(v.s)
    while True:
        r = short(v, part)
        if not r:
            return f"ok {int(time.time() - t0)}"
        if time.time() - t0 >= wait:
            return f"after {wait}s: {r}"
        time.sleep(5)


def probe(v: harness_run.Vm, cond: str) -> bool:
    t0, wait = time.time(), settings.changes_wait(v.s)
    while time.time() - t0 < wait:
        try:
            if int(v.one(f"SELECT COUNT(*) FROM {v.LOGQ} WHERE {cond}") or 0) >= 1:
                return True
        except (RuntimeError, OSError):
            pass
        time.sleep(5)
    return False


@tracing.traced(lambda v, n, part="before": f"changes-{n}-{part}")
def round_(v: harness_run.Vm, n: int, part: str = "before") -> None:
    """model-sql.py's changes for round n on every source; manifests m<n><part>-<i>.json. Each source's values
    are its own (--tenant), so a change applied to another source shows in that source's digest. --round-tables: only
    those tables (and their foreign key parents) change. The sources at once (on_sources): each one's changes are its
    own, in its own transaction. --synth: synth_source's events, every source's in one statement a table. When it's
    done is kept (v.written_at[n]: a round hook's latency counts from it), unless the source stamped it first."""
    before = getattr(v, "written_at", {}).get(n)
    harness_run.sources_of(v).round_(v, n, part)
    if getattr(v, "written_at", {}).get(n) == before:   # the source didn't stamp it (synth's: before landing)
        v.written_at = {**getattr(v, "written_at", {}), n: time.time()}


def vm_round(v: harness_run.Vm, n: int, part: str) -> None:
    """round_ on the VM's sources: model-sql.py's round on each, at once (on_sources). Each source table's
    baseline digest (v.src_base) moves by the rows the manifest's "touched" holds: their digest after the changes
    less before; a table it can't bound, or a source whose read or changes fail, loses its baseline (read in full
    at its next check)."""
    specs = {}
    if v.s.engine in run_claims.INCREMENTAL and getattr(v, "src_base", None):
        cols = {t["name"]: t["columns"] for t in harness_run.schema_tables(v)} if os.path.exists(v.file("schema.yaml")) else \
            {t["name"]: t["columns"] for t in v.model_tables}   # round 1 can come before the fetched schema
        specs = {t: run_claims.digest_spec(v, t, c) for t, c in cols.items()}
    sig = {t: run_claims.rendering(v, x) for t, x in specs.items()}

    def changes(db, sql) -> str:   # what failed, "" when nothing
        try:
            v.src_on(db, sql)
            return ""
        except (RuntimeError, OSError) as x:
            return f"the round's changes failed on {harness_run.LABEL[v.s.engine]}, {db.database}: {str(x)[:200]}"

    def one(db) -> tuple:
        """(what failed or "", {table: its baseline moved by the changed rows; None: to read again}). A thread
        reads v.src_base and round_ changes it once every source is done."""
        sql = v.msql("round", str(n), "--part", part, "--state", v.file(f"state-{db.i}.tsv"),
                     "--manifest", v.file(f"m{n}{part}-{db.i}.json"), "--tenant", str(db.i - 1),
                     *(["--keyless-changes"] if v.s.before else []),   # silver finds a keyless row by its row before
                     *(["--only", v.s.round_tables] if v.s.round_tables else []), db=db)
        if not specs:   # no baseline to keep
            return changes(db, sql), {}
        p, got = v.destp[db.i], {}
        try:
            with open(v.file(f"m{n}{part}-{db.i}.json")) as f:
                touched = json.load(f).get("touched")   # None: a model-sql.py without it
        except (OSError, ValueError):   # its changes still run; its baselines are read again
            touched = None
        # the tables whose baseline holds and whose changed rows the part bounds; a table not in touched, or "",
        # the part leaves alone (--only); every other one is read again
        held = {t: touched[t] for t in specs if touched and touched.get(t)
                and (v.src_base.get((t, p)) or ("",))[0] == sig[t]}
        moved = {t: None for t in specs if t not in held and (touched is None or touched.get(t, "") != "")}
        for when in ("before", "after"):
            if when == "after":
                bad = changes(db, sql)
                if bad:
                    return bad, {t: None for t in specs}
            try:
                got[when] = run_claims.touched_digests(v, db, specs, held)
            except (RuntimeError, OSError, ValueError) as x:
                v.log(f"{db.database}.{db.schema}: the changed rows' digest {when} round {n} failed, the baseline is "
                      f"read again: {str(x)[:200]}")
                moved.update({t: None for t in held})
                held = {}
        for t in held:
            b, a, (r0, d0) = got["before"].get(t), got["after"].get(t), v.src_base[(t, p)][1]
            moved[t] = (sig[t], (r0 - b[0] + a[0], d0 - b[1] + a[1])) if b and a else None
        return "", moved
    for db, (bad, moved) in zip(v.dbs, harness_run.on_sources(v, one)):
        if bad:
            v.claim(f"workload-{n}{'' if part == 'before' else '-' + part}", False, bad)
        for t, b in moved.items():
            if b is None:
                v.src_base.pop((t, v.destp[db.i]), None)
            else:
                v.src_base[(t, v.destp[db.i])] = b
                v.src_kept = True


def synth_round_(v: harness_run.Vm, n: int, part: str) -> None:
    """round_ on synthetic sources: synth_source's events, every source's in one statement a table; what the round
    landed in the change log (the log's history: rows, bytes) and how long it took kept in v.landing[n], for _rounds'
    landed_* (a gateway's: its change files written and copied in)."""
    try:   # what the round lands in the change log (the log's history), for _rounds' landed_*
        before = log_version(v.wh, v.log_table)
    except Exception as x:  # noqa: BLE001 -- a record only; the round goes on
        v.log(f"landing count skipped: {str(x)[:200]}")
        before = False
    t0 = time.time()
    synth_source.round_(v, n, part)
    took = round(time.time() - t0, 1)
    v.synth_round = n
    if before is not False:
        try:
            got = land.landed(v.wh, v.log_table, before)
            v.landing = {**getattr(v, "landing", {}), n: {"rows": got["rows"], "bytes": got["bytes"], "seconds": took}}
        except Exception as x:  # noqa: BLE001 -- a record only
            v.log(f"landing count skipped: {str(x)[:200]}")


@tracing.traced()
def probes(v: harness_run.Vm, part: str) -> bool:
    ok = True
    for i in range(1, v.s.nsrc + 1):
        ok &= probe(v, f"({harness_run.manifest(v, part, i)['probe']}) AND destination LIKE '{v.destp[i]}.%'")
    return ok


def changes_claim(v: harness_run.Vm, n: int, r: str, part: str, what: str) -> None:
    if r.startswith("ok"):
        v.claim(f"changes-{n}", True, what.format(s=r[3:], e=harness_run.expected(v, part)))
    else:
        v.claim(f"changes-{n}", False, f"fewer events than expected: {r}")


def audit_redo(v: harness_run.Vm, t: str) -> None:
    """MySQL's audit triggers name each column: after a schema change, t's are made again from its columns now (a
    trigger naming a dropped column fails every change to the table)."""
    if v.s.engine != "mysql":
        return
    try:
        out = v.src(f"SELECT column_name, IF(column_type = 'tinyint(1)', 'boolean', data_type) FROM "
                    f"information_schema.columns WHERE table_schema = '{v.db.schema}' AND table_name = '{t}' "
                    "ORDER BY ordinal_position;")
        cols = [{"name": c, "type": ty} for c, ty in (x.split("\t") for x in out.splitlines()[1:] if x.strip())]
        v.src(audit.triggers("mysql", [{"name": t, "columns": cols}], only=t, replace=True))
    except (RuntimeError, OSError, ValueError) as x:
        v.observe(f"audit-triggers-{t}", f"the audit triggers of {t} couldn't be made again: {str(x)[:200]}")


def schema_jobs_done(v: harness_run.Vm, n: int, timeout_s: int = 900) -> None:
    """CockroachDB runs an ALTER as a schema-change job in the background: until it ends, the changefeed still sends a
    dropped column (2026-12-15: TPC-B, TPC-DS and TPC-E's round 5, the drop not in schema_drift yet) and backfills the
    rows late. Round n's DDL waits for its jobs before the round's changes and checks (observed: how long)."""
    if v.s.engine != "cockroachdb":
        return
    t0 = time.time()
    left = "?"
    while time.time() - t0 < timeout_s:
        out = v.src("SELECT count(*) FROM [SHOW JOBS] WHERE job_type IN ('SCHEMA CHANGE', 'NEW SCHEMA CHANGE') "
                    "AND status NOT IN ('succeeded', 'failed', 'canceled', 'revert-failed');")
        left = (out.strip().splitlines() or ["", "?"])[-1].strip()
        if left == "0":
            break
        time.sleep(5)
    v.observe(f"schema-change-jobs-{n}", f"CockroachDB's schema-change jobs for round {n}'s ALTERs: "
                                       f"{'done' if left == '0' else f'{left} still running'} after {int(time.time() - t0)} s")


def new_capture(v: harness_run.Vm, n: int, man: str) -> None:
    """SQL Server, after round n's ALTERs: a new capture instance of the table they changed (its manifest's), so its
    changes carry the new columns (engines.mssql_new_capture). The other engines' capture follows an ALTER."""
    if v.s.engine != "sqlserver":
        return
    with open(v.file(man)) as f:
        t = json.load(f)["table"]
    v.src(engines.mssql_new_capture(v.db.schema, t, f"{v.db.schema}_{t}_r{n}"))
    v.observe(f"capture-instance-{n}", f"{v.db.database}.{v.db.schema}.{t}: capture instance {v.db.schema}_{t}_r{n} "
                                       "made after the ALTER (Debezium reads it from its start LSN)")


def alter(v: harness_run.Vm, n: int, part: str, man: str | None = None) -> str:
    """Round 4's or 5's SQL; a change the rounds' baselines can't follow, so they're all read again (v.src_base)."""
    v.src_base.clear()
    args = ["alter", str(n), "--part", part, "--state", v.file(f"state-{v.i}.tsv")]
    args += ["--manifest", v.file(man)] if man else []
    args += ["--gold", v.gold_file] if n == 5 and v.gold_file else []
    return v.msql(*args)
