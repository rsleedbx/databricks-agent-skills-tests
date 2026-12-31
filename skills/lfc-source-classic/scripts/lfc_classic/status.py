"""lfc_classic.status: one view of a classic cluster's test source, for debugging Debezium + Zerobus on it: the cluster's
state; the database (answers, listening, its log position); Debezium Server (running, streaming or failed, its last
ERROR lines, its offsets file); its producer status in the Volume; the change log's last write; the driver's disk.
Each problem line ends with the fix's anchor in references/debugging.md. Test and debug only, not a production
deployment (lfc-source-classic's SKILL.md, "Test and debug only").

    python -m lfc_classic status --name N [--engine E] [--producer /Volumes/c/s/v/<name>] [--log c.s.cdc_log]
    from lfc_classic import status; status.main(["--name", "N"])        # in a notebook (no --profile)

One Python command runs on the driver (facts_code), in an execution context like every other lfc_classic call;
nothing is changed there.
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from lfc_rest import compute as cluster

from . import TEST_ONLY, engines

DEBUG_PAGE = "skills/lfc-source-classic/references/debugging.md"
MARK = "LFC_STATUS "
READY, FAILED = "Starting streaming", "Engine has failed"   # zerobus_debezium.engines' markers in Debezium's log
# where workspace_server.install unpacks Debezium Server (tempfile.mkdtemp): the driver's temp folders
DBZ_DIRS = ("/tmp/debezium-server-*", "/local_disk0/tmp/debezium-server-*")
# the source's log position and what Debezium needs there, per engine: (label, SQL)
POSITION = {
    "postgres": [("slots", "SELECT slot_name, active, confirmed_flush_lsn, pg_current_wal_lsn(), "
                           "pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots"),
                 ("publications", "SELECT pubname FROM pg_publication")],
    "mysql": [("binlog", "SHOW MASTER STATUS")],
    "sqlserver": [("agent", "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE program_name LIKE 'SQLAgent%'"),
                  ("cdc_databases", "SELECT name FROM sys.databases WHERE is_cdc_enabled = 1")],
}
# a Debezium log line -> the fix's anchor (the failures this route has had)
LOG_FIXES = [("UC token is in invalid format", "zerobus-token"),
             ("4024", "zerobus-grants"), ("PERMISSION_DENIED", "zerobus-grants"),
             ("Address already in use", "debezium-port"),
             ("Unrecognized VM option", "java-options"), ("PrintGCDateStamps", "java-options"),
             ("replication slot", "pg-slot"), ("publication", "pg-publication"),
             ("SQL Server Agent", "sqlserver-agent")]
STALE_S = 600   # offsets or the change log unchanged this long while Debezium runs: worth a look


def facts_code(engine: str, database: str, producer: str, log_table: str, lines: int) -> str:
    """Python for the driver's execution context: the facts as one LFC_STATUS JSON line. Reads only."""
    e = engines.get(engine) if engine else None
    probes = {"ready": e.ready() if e else "", "port": e.port if e else 0, "version": e.version if e else "",
              "position": [(k, e.sql(q, database=database) if database else e.sql(q))
                           for k, q in POSITION.get(engine, [])] if e else []}
    return f"""
import glob, json, os, shutil, subprocess, time
p = {json.dumps(probes)}
f = {{"now": time.time()}}
def sh(c):
    r = subprocess.run(["bash", "-c", c], capture_output=True, text=True, timeout=120)
    return r.returncode, (r.stdout or "")[-4000:], (r.stderr or "")[-1000:]
f["slots"] = sorted(os.path.basename(x)[:-5] for x in glob.glob("/local_disk0/lfc/slots/*.json"))
if p["ready"]:
    f["db_ready"] = sh(p["ready"])[0] == 0
    f["listening"] = sh("ss -ltn | grep -q ':%d '" % p["port"])[0] == 0
    f["position"] = {{k: sh(q)[1].strip() for k, q in p["position"]}}
f["dbz_pids"] = sh("pgrep -f io.debezium.server")[1].split()
dirs = sorted((d for g in {json.dumps(list(DBZ_DIRS))} for d in glob.glob(g)), key=os.path.getmtime)
if dirs:
    d = dirs[-1]
    f["dbz_dir"] = d
    log = os.path.join(d, "debezium.log")
    if os.path.exists(log):
        with open(log, errors="replace") as fh:
            text = fh.read()
        f["dbz_state"] = max((text.rfind(m), m) for m in ({READY!r}, {FAILED!r}))[1] if (
            {READY!r} in text or {FAILED!r} in text) else ""
        f["dbz_errors"] = [ln[:400] for ln in text.splitlines() if " ERROR " in ln or "Exception" in ln][-{lines}:]
        f["dbz_log_age_s"] = time.time() - os.path.getmtime(log)
    off = os.path.join(d, "offsets.dat")
    if os.path.exists(off):
        f["offsets"] = {{"bytes": os.path.getsize(off), "age_s": time.time() - os.path.getmtime(off)}}
if {producer!r}:
    st = os.path.join({producer!r}, "status.json")
    f["producer"] = json.load(open(st)) if os.path.exists(st) else None
if {log_table!r}:
    try:
        h = spark.sql("DESCRIBE HISTORY {log_table} LIMIT 1").first()
        f["log_last_write_age_s"] = time.time() - h["timestamp"].timestamp()
        f["log_rows"] = spark.sql("SELECT count(*) FROM {log_table}").first()[0]
    except Exception as x:
        f["log_error"] = str(x)[:300]
u = shutil.disk_usage("/local_disk0") if os.path.isdir("/local_disk0") else None
f["disk_free_pct"] = round(100 * u.free / u.total, 1) if u else None
print("{MARK}" + json.dumps(f, default=str))
"""


def parse(out: str) -> dict:
    """facts_code's output: its facts."""
    for line in str(out or "").splitlines():
        if line.startswith(MARK):
            return json.loads(line[len(MARK):])
    raise RuntimeError(f"no status line in the driver's output: {str(out)[:300]}")


def problems(state: str, engine: str, f: dict) -> list:
    """(what's wrong, fix anchor) from the cluster's state and the driver's facts."""
    out = []
    if state != "RUNNING":
        return [(f"cluster is {state}: a database on its driver's local disk is gone with it", "cluster-terminated")]
    if engine and not f.get("db_ready"):
        out.append((f"{engine} doesn't answer on the driver", "db-not-up"))
    elif engine and not f.get("listening"):
        out.append((f"{engine} answers but nothing listens on its port", "db-not-up"))
    if not f.get("dbz_dir"):
        out.append(("no Debezium Server folder on this driver (not started here)", "debezium-not-started"))
    elif not f.get("dbz_pids"):
        out.append(("Debezium Server isn't running (its folder is there: it exited)", "debezium-exited"))
    if f.get("dbz_state") == FAILED:
        out.append(("Debezium logged 'Engine has failed'", "debezium-engine-failed"))
    seen = set()
    for ln in f.get("dbz_errors") or []:
        for needle, fix in LOG_FIXES:
            if needle in ln and fix not in seen:
                seen.add(fix)
                out.append((f"Debezium log: {ln[:160]}", fix))
    off = f.get("offsets")
    if f.get("dbz_pids") and off and off["age_s"] > STALE_S:
        out.append((f"Debezium's offsets unchanged for {int(off['age_s'])} s while it runs", "offsets-stuck"))
    pos = f.get("position") or {}
    if engine == "postgres" and "slots" in pos:
        if not pos["slots"]:
            out.append(("no replication slot on the database", "pg-slot"))
        elif "\tf\t" in f"\t{pos['slots']}\t".replace("\n", "\t"):
            out.append(("a replication slot isn't active (no reader)", "pg-slot"))
        if not pos.get("publications"):
            out.append(("no publication on the database", "pg-publication"))
    if engine == "sqlserver" and "agent" in pos:
        if pos["agent"].strip().splitlines()[-1:] in (["0"], []):
            out.append(("no SQL Server Agent session: CDC's capture jobs don't run", "sqlserver-agent"))
        if not pos.get("cdc_databases"):
            out.append(("no database has CDC enabled", "sqlserver-agent"))
    if f.get("log_error"):
        out.append((f"change log: {f['log_error'][:160]}", "no-rows"))
    elif f.get("dbz_pids") and f.get("log_last_write_age_s", 0) > STALE_S:
        out.append((f"change log's last write {int(f['log_last_write_age_s'])} s ago while Debezium runs", "no-rows"))
    prod = f.get("producer")
    if isinstance(prod, dict) and prod.get("state") == "failed":
        out.append((f"producer status failed: {prod.get('why', '')}", "debezium-exited"))
    if f.get("disk_free_pct") is not None and f["disk_free_pct"] < 10:
        out.append((f"/local_disk0 {f['disk_free_pct']}% free", "disk-full"))
    return out


def render(name: str, cid: str, state: str, engine: str, f: dict, probs: list) -> str:
    """The status block: what's there, then each problem with its fix."""
    lines = [f"status of {name} ({cid}) -- {TEST_ONLY}", f"cluster: {state}"]
    if state == "RUNNING":
        lines.append(f"slot records: {', '.join(f.get('slots') or []) or 'none'}")
        if engine:
            lines.append(f"database: {engine} {f.get('version', '')} answers={f.get('db_ready')} "
                         f"listening={f.get('listening')}")
            for k, v in (f.get("position") or {}).items():
                lines.append(f"  {k}: {' | '.join(v.splitlines()) or '(none)'}")
        pids = f.get("dbz_pids") or []
        lines.append(f"debezium: {'running pid ' + ','.join(pids) if pids else 'not running'}; "
                     f"state={f.get('dbz_state') or '-'}; folder={f.get('dbz_dir', '-')}")
        if f.get("offsets"):
            lines.append(f"  offsets: {f['offsets']['bytes']} bytes, written {int(f['offsets']['age_s'])} s ago")
        for ln in f.get("dbz_errors") or []:
            lines.append(f"  log: {ln}")
        if "producer" in f:
            lines.append(f"producer status: {json.dumps(f['producer'])}")
        if "log_rows" in f:
            lines.append(f"change log: {f['log_rows']} rows, last write {int(f['log_last_write_age_s'])} s ago")
        lines.append(f"disk /local_disk0: {f.get('disk_free_pct')}% free")
    if probs:
        lines.append("problems:")
        lines += [f"  {what} -- fix: {DEBUG_PAGE}#{fix}" for what, fix in probs]
    else:
        lines.append("problems: none found")
    return "\n".join(lines)


def status(api, name: str, engine: str = "", database: str = "", producer: str = "", log_table: str = "",
           lines: int = 10, shell=None) -> tuple:
    """(text, problems) for the cluster named name; shell: a Shell factory (tests)."""
    c = cluster.find(api, name)
    if not c:
        raise SystemExit(f"no cluster named {name}: run up first -- fix: {DEBUG_PAGE}#cluster-terminated")
    cid = c["cluster_id"]
    state = api.get(f"{cluster.CLUSTERS}/get", cluster_id=cid).get("state", "UNKNOWN")
    f = {}
    if state == "RUNNING":
        with (shell or cluster.Shell)(api, cid) as sh:
            f = parse(sh.python(facts_code(engine, database, producer, log_table, lines), timeout_s=300))
            if not engine and len(f.get("slots") or []) == 1 and f["slots"][0] in engines.ENGINES:
                engine = f["slots"][0]   # the one database on the driver: its position too
                f = parse(sh.python(facts_code(engine, database, producer, log_table, lines), timeout_s=300))
        if engine:
            f["version"] = engines.get(engine).version
    probs = problems(state, engine, f)
    return render(name, cid, state, engine, f, probs), probs


def add_args(p) -> None:
    p.add_argument("--name", "--cluster", dest="name", default="", help="the cluster (default: <you>-lfc-classic-<engine>)")
    p.add_argument("--engine", default="", help="the database on the driver (default: its one slot record)")
    p.add_argument("--database", default="", help="for the position queries (default: the engine's)")
    p.add_argument("--producer", default="", help="a producer's Volume folder: its status.json")
    p.add_argument("--log", default="", help="the change log table (catalog.schema.table): rows and last write")
    p.add_argument("--lines", type=int, default=10, help="Debezium's last ERROR lines shown")


def main(argv: list[str] | None = None, api=None) -> int:
    """Prints the status block; exit 1 when it found a problem."""
    ap = argparse.ArgumentParser(prog="python -m lfc_classic status", description=__doc__.split("\n\n")[0],
                                 epilog=TEST_ONLY)
    ap.add_argument("--profile")
    add_args(ap)
    a = ap.parse_args(argv)
    if api is None:
        from lfc_rest import Rest
        api = Rest.connect(a.profile)
    name = a.name
    if not name:
        user = api.me()["userName"].split("@")[0].replace(".", "")
        name = f"{user}-lfc-classic-{a.engine or 'postgres'}"
    text, probs = status(api, name, a.engine, a.database, a.producer, a.log, a.lines)
    print(text)
    return 1 if probs else 0


if __name__ == "__main__":
    sys.exit(main())
