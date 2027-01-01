"""vm_app: zerobus_debezium.vm's --app and --plan.

- --app mautic (MySQL): the source is a real application's database, made by the application. Mautic is installed
  into each database by the mautic-source skill's setup.py on the host (its own schema and sample data, a web
  container a database), the model is collected from the first one (lfc-source-catalog's MySQL catalog queries,
  canonical.convert), and in place of rounds 1 to 5, --app-rounds (default 2) rounds of the app's own traffic
  (traffic.py), each waited for in bronze by its last GTID, then silver and a digest of every table against every
  source (digests: rows and a CRC32 of every row, model-sql.py digest). No history check: the app's writes have no
  audit table to compare with.
- --plan auto | <plan.yaml> | none (auto: the default with --app): what each table gets in silver (cdc-table-plan).
  auto: classify.py on the model, corrected by truth/<model>.yaml (else the schema's role: lines). In silver: scd2
  keeps the table's history (<t>__history), append keeps its inserts (its change source without a key: lfc_log_silver
  appends), scd1 alone the current rows. With --plan-change (the default), after round 1 an edit of the plan as a
  customer would make it (a log made scd1, a dimension's history dropped, a fact given history), plan.py diff's
  actions checked, then applied by the next round (flowthrough rebuilds a table that leaves append; a history
  table without a position is built from the snapshot and the log), and checked again.

    from zerobus_debezium import vm_app
    vm_app.targets({"t": {"silver": ["scd1", "scd2"]}}, ["t"], {"t"}, HIST_SUFFIX)   # [("t", "t", "scd1"), ...]
"""
from __future__ import annotations

import base64
import io
import json
import os
import subprocess
import sys
import tarfile
import time

import yaml
from lfc_log_silver.history import SUFFIX as HIST_SUFFIX

from zerobus_debezium import settings

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
sys.path.insert(0, os.path.join(SKILLS, "lfc-source-catalog", "scripts"))
PLANS = os.path.join(SKILLS, "cdc-table-plan")
ACTIVITY_SQL = os.path.join(SKILLS, "lfc-source-catalog", "scripts", "collect-activity-mysql.sql")
SHIPPED = ("setup.py", "traffic.py", "mautic_host.py")   # the app's scripts, copied to the host
AUTH = "admin:Maut1cR0cks!"   # Mautic's sample admin (its fixtures' development password: setup.py)
BATCH = 30   # silver targets a digest query
PORT0 = 18100   # the first web port a source tries


def app_dir(app: str) -> str:
    return os.path.join(SKILLS, f"{app}-source", "scripts")


def placeholder(work: str) -> str:
    """The model before the app makes it: no tables (collect() writes the real one)."""
    path = os.path.join(work, "app-model.yaml")
    with open(path, "w") as f:
        f.write("tables: []\n")
    return path


# --- the source: the app installs itself -------------------------------------------------------------------------------
def installer(v):
    """install(run, db) for source.start: the app's scripts onto the host once, then setup.py into db with a web
    container on a free port (v.app_ports, v.apps: its containers, for cleanup)."""
    v.app_ports, v.apps = {}, []
    rd, app = v.rd, v.s.app

    def install(r, db) -> None:
        if not v.app_ports:
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w") as tar:
                for f in SHIPPED:
                    tar.add(os.path.join(app_dir(app), f), arcname=f)
            v.go(f"mkdir -p {rd}/app && base64 -d | tar -xf - -C {rd}/app", base64.b64encode(buf.getvalue()).decode())
        port = PORT0 + db.i
        while v.go(f"ss -ltnH 'sport = :{port}' | grep -c . || true").strip() not in ("", "0"):
            port += v.s.nsrc
        name = v.n.app_web(app, db.i)
        v.apps.append(name)   # before setup.py: a failed start still leaves its container for cleanup
        t0 = time.time()
        out = v.go(f"NET={v.n.network} DB_HOST=mysql DB_PW_FILE={rd}/mysql.pw DIR={rd}/app/{db.i} NAME={name} "
                   f"PODMAN='{v.P}' python3 {rd}/app/setup.py {db.database} {port}")
        v.app_ports[db.i] = port
        v.log(f"{out.strip().splitlines()[-1] if out.strip() else db.database} ({int(time.time() - t0)}s)")
    return install


def rows_of(text: str) -> list[list]:
    """mysql -B's rows (after its header) as lists, NULL as None."""
    return [[None if c == "NULL" else c for c in x.split("\t")] for x in text.splitlines()[1:] if x.strip()]


def collect(v, db) -> str:
    """The app's model: db's catalog (its columns, keys and sizes: lfc-source-catalog's MySQL queries, run in the
    container) in statschema's canonical format, <work>/app-model.yaml (and its stats)."""
    from lfc_source_catalog.canonical import convert, write
    from lfc_source_catalog.catalog import query_text, sizes
    from lfc_source_catalog.introspect import ENGINES, SQL, raw
    cols_q, keys_q, _ = ENGINES["mysql"]
    fill = {"__SCHEMA__": db.database}

    def q(f: str | None = None, folder: str | None = SQL) -> str:
        return v.src(query_text("mysql", db.database, file=f, folder=folder if f else None, fill=fill) + ";\n")

    def sized(f):
        text = q(f, None)
        head = text.splitlines()[0].split("\t") if text.strip() else []
        return [dict(zip(head, r)) for r in rows_of(text)]
    schema, stats = convert(raw(rows_of(q(cols_q)), rows_of(q(keys_q)), sizes(sized, "mysql"), "mysql",
                                db.database))
    path = os.path.join(v.w, "app-model.yaml")
    write(schema, stats, path, os.path.join(v.w, "app-stats.yaml"))
    return path


def make_source(v) -> None:
    """--app: MySQL, the app into each database (installer), its model collected from the first, the rows counted:
    model-fill (an app leaves most of its tables empty until they're used: none need rows)."""
    from zerobus_debezium import source
    from zerobus_debezium.vm import Stop, counts
    s = v.s
    try:
        src = source.start(v.go, s, v.n, "", v.model_yaml, log=v.log, install=installer(v))
    except source.Failed as x:
        raise Stop(str(x)) from None
    v.dbs, v.tables, v.version = src.dbs, src.tables, src.version
    try:
        v.model_yaml = collect(v, v.dbs[0])
    except (RuntimeError, OSError, KeyError, ValueError) as x:
        v.claim("model-fill", False, f"the {s.app} schema couldn't be collected: {str(x)[:300]}")
        raise Stop("model-fill", 1) from None
    with open(v.model_yaml) as f:
        v.model_tables = [t for t in yaml.safe_load(f)["tables"] if t["name"] in set(v.tables)]
    filled = []
    for db in v.dbs:
        v.use(db.i)
        c = counts(v)
        v.write(f"counts-{db.i}.tsv", "".join(f"{t}\t{k}\n" for t, k in c))
        if len(c) != len(v.model_tables):
            v.claim("model-fill", False, f"{db.database}: rows counted in {len(c)} of {len(v.model_tables)} tables")
            raise Stop("model-fill", 1)
        filled.append(f"{db.database}: {len(c)} tables, {sum(k for _, k in c)} rows, "
                      f"{sum(1 for _, k in c if not k)} empty")
    v.use(1)
    v.claim("model-fill", True, f"{s.app} installed by itself into {s.nsrc} database(s) (its install, then its "
                                f"fixtures: setup.py), {len(v.model_tables)} tables, schema collected from "
                                f"{v.dbs[0].database} (lfc-source-catalog's MySQL catalog queries): {'; '.join(filled)}")
    v.nodedup = ""
    low = {t.lower() for t in v.tables}
    v.hs = HIST_SUFFIX


# --- the plan --------------------------------------------------------------------------------------------------------
def make_plan(v) -> dict | None:
    """--plan's plan in <work>/_plan.yaml and the run's volume (None: --plan none), applied (use_plan); observed:
    the tables by role, by silver and by who decided."""
    s = v.s
    if s.plan == "none":
        return None
    if s.plan == "auto":
        rv = os.path.join(PLANS, "truth", f"{s.model}.yaml")
        p = subprocess.run([sys.executable, "-I", os.path.join(PLANS, "scripts", "classify.py"), v.model_yaml,
                            "--model", s.model, "--review", rv if os.path.exists(rv) else "schema"],
                           capture_output=True, text=True)
        if p.returncode:
            raise RuntimeError(f"classify.py: {p.stderr.strip()[-300:]}")
        text = p.stdout
    else:
        with open(s.plan) as f:
            text = f.read()
    v.write("_plan.yaml", text)
    plan = yaml.safe_load(text) or {}
    use_plan(v, plan)
    tb = list((plan.get("tables") or {}).values())

    def by(k):
        out: dict = {}
        for t in tb:
            x = "+".join(t.get(k) or []) if isinstance(t.get(k), list) else str(t.get(k))
            out[x] = out.get(x, 0) + 1
        return ", ".join(f"{x} {n}" for x, n in sorted(out.items()))
    v.observe("table-plan", f"{by('role')} (silver: {by('silver')}); decided by {by('decided_by')}")
    return plan


def use_plan(v, plan: dict) -> None:
    """The plan in silver's terms: v.hist, the keyed tables whose history is kept (scd2; a table the plan doesn't
    name keeps it); v.appended, the tables kept as their inserts (append); uploaded where the run's readers find it."""
    want = plan.get("tables") or {}
    v.plan = plan
    v.hist = {t for t in v.keyed if "scd2" in (want.get(t) or {}).get("silver", ["scd2"])}
    v.appended = {t for t, x in want.items() if list(x.get("silver") or []) == ["append"]}
    v.upload(f"{v.vol}/_plan.yaml", v.read("_plan.yaml").encode())


def targets(plan_tables: dict, tables: list, hist: set, hs: str) -> list[tuple]:
    """What silver holds per the plan: (source table, its silver table, kind) a target; scd2's the history view's
    current versions. A table the plan doesn't name: scd1, and scd2 with a key."""
    out = []
    for t in tables:
        kinds = list((plan_tables.get(t) or {}).get("silver") or ["scd1"])
        out += [(t, t, k) for k in kinds if k != "scd2"][:1]
        if t in hist:
            out.append((t, f"{t}{hs}", "scd2"))
    return out


# --- the checks: every target against every source --------------------------------------------------------------------
def digests(v, step: str) -> None:
    """app-tables-<step>: per source, each silver target's rows and digest against the source table's (history: its
    current versions). An appended table keeps the rows as inserted, so one the source updated since differs there
    by design: observed (app-appended-<step>), not failed."""
    from zerobus_debezium.vm import hist_tables
    tg = targets((getattr(v, "plan", None) or {}).get("tables") or {}, v.tables, hist_tables(v), v.hs)
    schema = v.file("schema.yaml")
    bad, obs, nt, nr = [], [], 0, 0
    try:
        for db in v.dbs:
            v.use(db.i)
            names = ",".join(sorted({t for t, _, _ in tg}))
            src = {r[0]: (r[1], r[2]) for r in rows_of(v.src(v.msql("digest", "--side", "source", "--tables", names,
                                                                    schema=schema)))}
            got: dict = {}
            for k in range(0, len(tg), BATCH):
                part = tg[k:k + BATCH]
                w = f"_source = '{v.destp[db.i]}'"
                sqls = []
                for kind, where in (("cur", w), ("scd2", f"{w} AND __END_AT IS NULL")):
                    ts = ",".join(f"{t}:{st}" for t, st, kd in part if (kd == "scd2") == (kind == "scd2"))
                    if ts:
                        sqls.append(v.msql("digest", "--side", "databricks", "--prefix", v.T, "--tables", ts,
                                           "--where", where, schema=schema).strip().rstrip(";"))
                for r in v.q(" UNION ALL ".join(sqls)):
                    got[r[0]] = (str(r[1]), str(r[2]))
            for t, st, kind in tg:
                nt += 1
                a, b = src.get(t, ("0", "0")), got.get(st, ("0", "0"))
                if a == b:
                    nr += int(a[0])
                elif kind == "append":
                    obs.append(f"{st}({db.database}: source {' '.join(a)}, silver {' '.join(b)})")
                else:
                    bad.append(f"{st}({db.database}: source {' '.join(a)}, silver {' '.join(b)})")
    except (RuntimeError, OSError) as x:
        v.use(1)
        v.claim(f"app-tables-{step}", False, f"the digests didn't run: {str(x)[:300]}")
        return
    v.use(1)
    v.claim(f"app-tables-{step}", not bad,
            f"every silver table per the plan equals each source's table (rows and a CRC32 digest of every row; "
            f"history: its current versions): {nt} targets over {v.s.nsrc} source(s), {nr} rows" if not bad else
            f"differ: {' '.join(bad)[:700]}")
    if obs:
        v.observe(f"app-appended-{step}", "appended tables whose source rows were since updated or deleted (append "
                                          f"keeps rows as inserted): {' '.join(obs)[:600]}")


# --- the rounds: the app's traffic --------------------------------------------------------------------------------------
def gtid(v) -> int:
    """The source server's last transaction (its GTID's number; every database is on the one server)."""
    out = v.src("SELECT @@global.gtid_executed AS g;\n").splitlines()[-1].strip()
    return int(out.rsplit(":", 1)[-1].split("-")[-1]) if ":" in out else 0


def app_round(v, n: int) -> bool:
    """app-changes-<n>: the app's traffic on every source, one after another (traffic.py on the host), then each
    source's last transaction (the server's GTID right after its traffic: its database's) among its own events in
    bronze within --wait (each source its own producer, each at its own pace)."""
    want = {}
    for db in v.dbs:
        v.use(db.i)
        out = v.go(f"BASE=http://127.0.0.1:{v.app_ports[db.i]} AUTH='{AUTH}' WEB={v.apps[db.i - 1]} PODMAN='{v.P}' "
                   f"SEED={n}{db.i} python3 {v.rd}/app/traffic.py 2>&1 || true")
        v.log("\n".join(f"  {db.database}: {x}" for x in out.splitlines() if not x.endswith(" ok")))
        if any(x.endswith("failed") and not x.endswith(" 0 failed") for x in out.splitlines()):
            v.observe(f"app-traffic-{n}-{db.i}", f"{db.database}: {'; '.join(out.splitlines())[:400]}")
        want[db.i] = gtid(v)
    v.use(1)
    t0, got, of = time.time(), {}, {v.destp[i].split(".")[0]: i for i in want}   # a source by its prefix
    while True:
        got = {of[r[0]]: int(r[1] or 0) for r in v.q(
            f"SELECT substring_index(destination, '.', 1), MAX(CAST(regexp_extract(value:source:gtid::STRING, "
            f"':([0-9]+)$', 1) AS BIGINT)) FROM {v.log_table} GROUP BY 1") if r[0] in of}   # {source: newest GTID}
        late = [i for i, g in want.items() if got.get(i, 0) < g]
        if not late or time.time() - t0 >= settings.changes_wait(v.s):
            break
        time.sleep(10)
    if late:
        v.claim(f"app-changes-{n}", False, "; ".join(f"{v.destp[i]}: the last transaction, GTID {want[i]}, isn't in "
                                                     f"bronze after {settings.changes_wait(v.s)}s "
                                                     f"(has {got.get(i, 0)})" for i in late))
        return False
    ops = ", ".join(f"{r[0]} {r[1]}" for r in v.q(f"SELECT operation, COUNT(*) FROM {v.log_table} GROUP BY 1 ORDER BY 1"))
    v.claim(f"app-changes-{n}", True, f"round {n} of {v.s.app}'s traffic on {v.s.nsrc} source(s): each source's "
                                      f"last transaction in bronze within {int(time.time() - t0)}s; {ops} events in "
                                      f"bronze so far")
    return True


def plan_change(v, run_silver) -> None:
    """After round 1: an edit of the plan as a customer would make it (a log made scd1: rebuilt; a dimension's
    history dropped; a fact given history: added), what plan.py diff says it takes (plan-diff), then applied by a
    silver round (plan-apply): the rebuild and the new history are lfc_log_silver's; a dropped history table stays,
    no longer kept (observed)."""
    from zerobus_debezium.vm import counts, silver_of
    plan = v.plan
    tb = plan["tables"]
    v.use(1)
    rows = {t for t, k in counts(v) if k > 0}

    def pick(ok):
        return next((t for t in sorted(tb) if t in rows and t in v.keyed and ok(tb[t])), None)
    a = pick(lambda x: list(x.get("silver") or []) == ["append"])
    b = pick(lambda x: x.get("role") == "dimension" and list(x.get("silver") or []) == ["scd1", "scd2"])
    c = pick(lambda x: x.get("role") == "fact" and list(x.get("silver") or []) == ["scd1"])
    if not (a and b and c):
        v.observe("plan-diff", f"no table to edit: append {a}, dimension {b}, fact {c} (keyed, with rows)")
        return
    v.write("plan-before.yaml", v.read("_plan.yaml"))
    for t, sv in ((a, ["scd1"]), (b, ["scd1"]), (c, ["scd1", "scd2"])):
        tb[t].update(silver=sv, decided_by="customer")
    v.write("_plan.yaml", yaml.safe_dump(plan, sort_keys=False, width=140, default_flow_style=None))
    p = subprocess.run([sys.executable, "-I", os.path.join(PLANS, "scripts", "plan.py"), "diff",
                        v.file("plan-before.yaml"), v.file("_plan.yaml"), "--schema", v.file("schema.yaml"), "--json"],
                       capture_output=True, text=True)
    try:
        dj = json.loads(p.stdout)
    except ValueError:
        v.claim("plan-diff", False, f"plan.py diff gave: {(p.stdout + p.stderr)[:400]}")
        return
    got = sorted(f"{x['action']} {x['target']}" for x in dj.get("actions") or [])
    want = sorted([f"add {c}{HIST_SUFFIX}", f"drop {b}{HIST_SUFFIX}", f"rebuild {a}"])   # plan.py's names (its HIST)
    v.observe("plan-diff", f"edit: {a} append -> scd1, {b} scd2 dropped, {c} scd2 added; plan.py diff (exit "
                           f"{p.returncode}): {'; '.join(got)}")
    v.claim("plan-diff", got == want, f"plan.py diff: rebuild {a}, drop {b}{HIST_SUFFIX} (asks first: it goes with its "
                                      f"history), add {c}{HIST_SUFFIX}; full refresh of {dj.get('refresh')}"
            if got == want else f"plan.py diff gave: {json.dumps(dj)[:400]}")
    use_plan(v, plan)
    v.wh.sql(f"DROP VIEW IF EXISTS {v.T}.`{b}{v.hs}`")   # the run's view of it: the plan no longer keeps it
    v.view_cols = None   # the views again: c's history is new
    st, err = run_silver(v)
    have = ({r[1] for r in v.q(f"SHOW TABLES IN {silver_of(v, 1)}")}   # (database, tableName, isTemporary)
            if st == "COMPLETED" else set())
    now = [x for x in (a, f"{b}{HIST_SUFFIX}", f"{c}{HIST_SUFFIX}") if x in have]
    v.claim("plan-apply", st == "COMPLETED" and a in have and f"{c}{HIST_SUFFIX}" in have,
            f"the edited plan applied by a silver round ({a} rebuilt keyed, {c}{HIST_SUFFIX} built from the snapshot and "
            f"the log): {st}; tables now: {', '.join(now)}" if st == "COMPLETED" else f"silver: {st} {err[:300]}")
    v.observe("plan-dropped-table", f"{b}{HIST_SUFFIX} after the plan stopped keeping it: "
                                    f"{'still in the catalog, no longer updated' if f'{b}{HIST_SUFFIX}' in have else 'gone'}")


def activity(v) -> None:
    """plan-with-activity: the inserts, updates and deletes the rounds made (collect-activity-mysql.sql), and what
    classify.py says with them next to the relations alone (both against the app's checked tables)."""
    db = v.dbs[0]
    try:
        out = v.go(f"{v.P} exec -i {v.n.source} sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD exec mysql -uroot -N -B -r'",
                   f"SET @db='{db.database}';\n" + open(ACTIVITY_SQL).read())
    except (RuntimeError, OSError) as x:
        v.observe("plan-with-activity", f"the activity couldn't be read: {str(x)[:200]}")
        return
    if not out.strip():
        return
    v.write("activity.json", out)
    tr = os.path.join(PLANS, "truth", f"{v.s.model}.yaml")
    tr = tr if os.path.exists(tr) else "schema"

    def cls(*more):
        p = subprocess.run([sys.executable, "-I", os.path.join(PLANS, "scripts", "classify.py"), v.model_yaml,
                            "--model", v.s.model, *more, "--truth", tr], capture_output=True, text=True)
        return ((p.stdout + p.stderr).strip().splitlines() or [""])[-1]
    v.observe("plan-with-activity", f"relations only: {cls()}; with this run's activity: "
                                    f"{cls('--activity', v.file('activity.json'))}")


def rounds(v, run_silver, hook) -> None:
    """--rounds app: silver's first round and every target at T, then --app-rounds rounds of the app's traffic, each
    followed by silver and the digests; after round 1 the plan edit (--plan-change); the round hook after rounds 1
    to 3; then the rounds' activity against the plan."""
    t0 = time.time()
    st, err = run_silver(v)
    v.claim("silver-update-1", st == "COMPLETED", f"the first round over {len(v.tables)} source table(s) from "
                                                  f"{v.s.nsrc} source(s), per the plan: {int(time.time() - t0)}s"
            if st == "COMPLETED" else f"silver: {st} after {int(time.time() - t0)}s: {err[:400]}")
    if st != "COMPLETED":
        return
    digests(v, "at-T")
    for n in range(1, v.s.app_rounds + 1):
        if not app_round(v, n):
            break
        st, err = run_silver(v)
        if st != "COMPLETED":
            v.claim(f"silver-update-r{n}", False, f"{st}: {err[:400]}")
            break
        digests(v, f"r{n}")
        if n <= 3:
            hook(v, n)
        if n == 1 and v.s.plan_change and getattr(v, "plan", None):
            plan_change(v, run_silver)
            digests(v, "r1-plan")
    activity(v)
