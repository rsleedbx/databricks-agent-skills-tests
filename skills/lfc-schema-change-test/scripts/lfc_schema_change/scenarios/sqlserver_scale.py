"""sqlserver-scale: many tables in one pipeline. Answers a field question (INGESTION_GATEWAY_OPERATION_TIMEOUT.REINITIALIZATION:
when does a pipeline with many tables hit it?). COPIES copies of a model in source schemas <model>_0001 .. <model>_NNNN,
built inside SQL Server from a workload file (WORKLOAD_JSON, lfc-workload-contract): change tracking on keyed tables and
CDC on keyless ones; then one pipeline over all of it. Records: the pipeline create accepted or refused; the time from the
first update's start until every table has its source row count; the errors (REINITIALIZATION timeouts among them); then
one change per copy and whether each arrives.

The source database is kept for the next run (KEEP_SOURCE=0 drops it): SOURCE_DB, default <prefix>_scale_<model>_x<copies>
_sf<sf>. A run reuses it when every table is there and tracked, else restores it from the backup the first build wrote
(/var/opt/mssql/backup/<db>.bak in the container), else builds it.
COPIES=10, FILLS=4 (copies filled at once; at 8 the VM's sshd started refusing connections), OBJECTS=schema (one schema
object per source schema, each into its own destination schema <S>_<model>_NNNN) or table (one table object per table,
all into <S>, named <table>_NNNN). DISK_MBPS: the source disk limit the run is under, recorded only. BUILD_HERE=1 builds
from this machine; else the bundle goes to the VM (VM_IP, MSSQL_CONTAINER, SSH_KEY, VM_USER).
"""
from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

from lfc_source_contract import sqlserver
from lfc_source_contract.srcsql import exports

from .. import SKILLS
from ._shell import ask, errs_text, grep1, num, output_of, quiet

SHORT = "scale"
BACKUP_DIR = "/var/opt/mssql/backup"


def copy_name(model: str, i: int) -> str:
    return f"{model}_{i:04d}"


def workload(r) -> dict:
    """The workload file's exports. workload_env.py validates it (it exits 2 with one line when the file breaks contract
    1); LFC_WORKLOAD_ENV: where it is."""
    exe = r.e.get("LFC_WORKLOAD_ENV") or str(SKILLS / "lfc-workload-contract/scripts/workload_env.py")
    p = subprocess.run([sys.executable, exe, r.e["WORKLOAD_JSON"]], capture_output=True, text=True, check=False)
    if p.returncode:
        raise r.Setup((p.stderr or p.stdout).strip()[-300:] or "workload_env.py failed")
    return exports(p.stdout)


def can(r, sql: str) -> bool:
    try:
        r.src(sql, "master")
    except Exception:  # noqa: BLE001
        return False
    return True


def tracked(r, name: str) -> str:
    """The tracked tables of the source database ("-1": no such database; "" when the server didn't answer)."""
    return re.sub(r"\s", "", ask(r, f"SET NOCOUNT ON; IF DB_ID('{name}') IS NULL SELECT -1 ELSE SELECT (SELECT COUNT(*) FROM "
                                    f"[{name}].sys.change_tracking_tables) + (SELECT COUNT(*) FROM [{name}].sys.tables WHERE "
                                    "is_tracked_by_cdc = 1);\n", "master"))


def run(r) -> None:
    if not r.e.get("WORKLOAD_JSON"):
        raise r.Setup("set WORKLOAD_JSON to a workload file (the workload.sh of lfc-source-datagen writes one)")
    r.keep_source = r.e.get("KEEP_SOURCE", "1") == "1"   # the shell's default: kept for the next run
    wl = workload(r)
    model, sf = wl["WL_MODEL"], wl["WL_SCALE"]
    copies = int(r.e.get("COPIES") or 10)
    fills = int(r.e.get("FILLS") or 4)
    objects = r.e.get("OBJECTS") or "schema"
    nt = int(wl["WL_NTABLES"])
    total = nt * copies
    name = r.e.get("SOURCE_DB") or f"{r.prefix}_scale_{model}_x{copies}_sf{sf.replace('.', 'p')}"
    r.db = sqlserver.Database(r.src, name, r.conn_user, log=r.log, sleep=r.sleep)   # the scale's own source database
    bak = f"{BACKUP_DIR}/{name}.bak"
    r.log(f"source database {name} (kept after the run: {'yes' if r.keep_source else 'no'})")
    r.log(f"{model} at SF {sf}: {nt} tables per copy, {copies} copies = {total} tables")
    schemas = ",".join(copy_name(model, i) for i in range(1, copies + 1))

    # the source: reuse the kept database, or restore its backup, or build it
    have = tracked(r, name)
    if not re.fullmatch(r"-?\d+", have):   # no clear answer is not "incomplete": dropping would lose a build of hours
        raise r.Setup(f"the source didn't answer how many tables of {name} are tracked; nothing was changed")
    if have == "-1" and can(r, f"SET NOCOUNT ON; RESTORE HEADERONLY FROM DISK = '{bak}';\n"):
        r.log(f"restoring {name} from {bak}")
        try:
            r.src(f"RESTORE DATABASE [{name}] FROM DISK = '{bak}' WITH KEEP_CDC;\n", "master")
        except Exception as e:  # noqa: BLE001
            raise r.Setup(f"restore failed: {grep1(output_of(e), 'Msg', 300)}")
        quiet(r, "EXEC sys.sp_cdc_add_job @job_type = 'capture'; EXEC sys.sp_cdc_add_job @job_type = 'cleanup';\n")
        have = tracked(r, name)
        if not re.fullmatch(r"-?\d+", have):
            raise r.Setup(f"the source didn't answer after restoring {name}; nothing was dropped")
    # the count is clear from here: KEEP_SOURCE=0 makes the database this run's to drop (its name has no epoch)
    r.owns_source = not r.keep_source
    # the tracked count covers every tracked table (the utility objects track their DDL audit table too)
    reused = num(have) >= total
    if reused:
        r.log(f"reusing {name}: {have} tracked tables")
        quiet(r, f"CREATE USER {r.conn_user} FOR LOGIN {r.conn_user};\n")
        quiet(r, f"EXEC dbo.lakeflowFixPermissions @User = '{r.conn_user}', @Tables = 'SCHEMAS:{schemas}';\n")
    else:
        if have != "-1":
            r.log(f"{name} is incomplete ({have} tracked): dropping it to build again")
            quiet(r, f"USE {name};\nEXEC sys.sp_cdc_disable_db;\nGO\nUSE master;\nALTER DATABASE {name} SET SINGLE_USER WITH "
                     f"ROLLBACK IMMEDIATE;\nDROP DATABASE {name};\n", "master")
        r.db.create("SELECT 1;")
        with tempfile.TemporaryDirectory() as w:
            t0 = int(r.clock())
            if r.e.get("BUILD_HERE") == "1":
                build_here(r, wl, name, copies, fills)
            else:
                build_on_vm(r, wl, name, copies, fills, Path(w))
            r.log(f"source built in {int(r.clock()) - t0}s")

    src_rows = source_tables(r, model, total)
    if not reused:
        track_and_backup(r, model, schemas, nt, copies, bak, name)

    pipeline_and_loads(r, wl, model, copies, objects, src_rows)


def build_here(r, wl: dict, name: str, copies: int, fills: int) -> None:
    """The workload's fill command, run from this machine against the source (its MSSQL is the source command)."""
    env = {**os.environ, **r.src.env, "MSSQL": f"env SQLCMD_FLAGS=-b\\ -y\\ 0 {r.src.cmd} {name}"}
    p = subprocess.run(shlex.split(wl["WL_FILL"]) + [wl["WL_DDL"], wl["WL_MODEL"], "1", str(copies), str(fills)],
                       env=env, capture_output=True, text=True, check=False)
    for ln in p.stdout.splitlines():
        if not ln.startswith("done"):
            r.log(ln)
    if p.returncode:
        raise r.Setup("source build failed")


def build_on_vm(r, wl: dict, name: str, copies: int, fills: int, work: Path) -> None:
    """The build on the database's VM (the workload's bundle and fill commands): not as hundreds of SSH calls from here,
    so a laptop's network drop only delays the polling. Polls the build's log every 30 s."""
    vm_ip, container = r.e.get("VM_IP", ""), r.e.get("MSSQL_CONTAINER", "")
    if not vm_ip or not container:
        raise r.Setup("BUILD_HERE=0 builds on the VM: set VM_IP and MSSQL_CONTAINER (or BUILD_HERE=1)")
    if not wl.get("WL_BUNDLE"):
        raise r.Setup("the workload file has no bundle_cmd: the VM build needs one (or set BUILD_HERE=1)")
    key = os.path.expanduser(r.e.get("SSH_KEY") or "~/.ssh/lfc_test_rsa")
    user = r.e.get("VM_USER") or "azureuser"
    ssh = ["ssh", "-i", key, "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", f"{user}@{vm_ip}"]
    scp = ["scp", "-q", "-i", key, "-o", "BatchMode=yes", "-o", "ConnectTimeout=15"]
    run_dir = f"/tmp/lfc-build-{name}"
    tgz = work / "datagen.tgz"
    subprocess.run(shlex.split(wl["WL_BUNDLE"]) + [str(tgz)], capture_output=True, check=False)
    sq = work / "sq"   # the VM-side client: SQL on stdin into sqlcmd in the container, the sa password read inside it
    sq.write_text("#!/usr/bin/env bash\n"
                  f"podman --remote --url unix:///run/podman/podman.sock exec -i {container} sh -c 'f=$(mktemp); cat > $f; "
                  f"/opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P \"$MSSQL_SA_PASSWORD\" -b -y 0 -d {name} -i $f; "
                  "rc=$?; rm -f $f; exit $rc'\n")
    made = subprocess.run(ssh + [f"rm -rf {run_dir} && mkdir -p {run_dir}"], capture_output=True, check=False)
    copied = subprocess.run(scp + [str(tgz), wl["WL_DDL"], str(sq), f"{user}@{vm_ip}:{run_dir}/"], capture_output=True,
                            check=False)
    if made.returncode or copied.returncode:
        raise r.Setup("copy to the VM failed")
    fill = (f"{wl['WL_FILL_IN_BUNDLE']} {Path(wl['WL_DDL']).name} {wl['WL_MODEL']} 1 {copies} {fills}")
    start = (f"cd {run_dir} && tar xzf datagen.tgz && chmod +x sq && MSSQL={run_dir}/sq nohup {fill} > build.log 2>&1 "
             "< /dev/null &")
    started = subprocess.run(ssh + [start], capture_output=True, check=False)
    if started.returncode:
        raise r.Setup("starting the build on the VM failed")
    r.log(f"building on the VM: {run_dir}/build.log")
    last = ""
    while True:
        r.sleep(30)
        poll = (f"tail -1 {run_dir}/build.log; grep -c '^done' {run_dir}/build.log; "
                f"grep '^failed' {run_dir}/build.log | head -3")
        p = subprocess.run(ssh + [poll], capture_output=True, text=True, check=False)
        if p.returncode:   # a drop: try again
            continue
        st = p.stdout.splitlines()
        cur = st[1] if len(st) > 1 else ""
        if cur != last:
            r.log(f"  {cur} of {copies} copies built")
            last = cur
        first = st[0] if st else ""
        if first == "all done":
            break
        if first == "finished with failures":
            raise r.Setup(f"source build failed: {' '.join(st[2:])}")


def source_tables(r, model: str, total: int) -> list:
    """(schema.table, rows) of the model's tables in the source database; SourceError-free: the count must be total."""
    text = r.db.sql(f"SET NOCOUNT ON; SELECT SCHEMA_NAME(t.schema_id) + '.' + t.name, SUM(p.rows) FROM sys.tables t JOIN "
                    "sys.partitions p ON p.object_id = t.object_id AND p.index_id < 2 WHERE SCHEMA_NAME(t.schema_id) LIKE "
                    f"'{model}[_]%' GROUP BY t.schema_id, t.name ORDER BY 1;\n")
    rows = [(re.sub(r"[ \t]+", "\t", ln).split("\t") + [""])[:2] for ln in text.splitlines() if ln.strip()]
    if len(rows) != total:
        raise r.Setup(f"source has {len(rows)} tables, expected {total}")
    return rows


def track_and_backup(r, model: str, schemas: str, nt: int, copies: int, bak: str, name: str) -> None:
    """Change tracking on the keyed tables, CDC on the keyless ones (change tracking needs a primary key), the check
    that all are tracked, then a backup for the next run."""
    r.db.utility_objects()
    try:
        ct_out = r.db.sql(f"EXEC dbo.lakeflowSetupChangeTracking @Tables = 'SCHEMAS:{schemas}', @User = '{r.conn_user}', "
                          "@CreateDdlSupportingObjects = 1;\n")
    except Exception as e:  # noqa: BLE001  the count below decides
        ct_out = output_of(e)
    keyless = [ln.replace(" ", "") for ln in ask(
        r, f"SET NOCOUNT ON; SELECT SCHEMA_NAME(t.schema_id) + '.' + t.name FROM sys.tables t WHERE SCHEMA_NAME(t.schema_id) "
           f"LIKE '{model}[_]%' AND NOT EXISTS (SELECT 1 FROM sys.key_constraints k WHERE k.parent_object_id = t.object_id AND "
           "k.type = 'PK');\n").splitlines() if ln.replace(" ", "")]
    if keyless:
        quiet(r, "".join(f"EXEC dbo.lakeflowSetupChangeDataCapture @Tables = '{k}', @User = '{r.conn_user}';\n"
                         for k in keyless))
    quiet(r, f"EXEC dbo.lakeflowFixPermissions @User = '{r.conn_user}', @Tables = 'SCHEMAS:{schemas}';\n")
    tracked_n = re.sub(r"\s", "", ask(
        r, f"SET NOCOUNT ON; SELECT (SELECT COUNT(*) FROM sys.change_tracking_tables c JOIN sys.tables t ON t.object_id = "
           f"c.object_id WHERE SCHEMA_NAME(t.schema_id) LIKE '{model}[_]%') + (SELECT COUNT(*) FROM sys.tables t WHERE "
           f"is_tracked_by_cdc = 1 AND SCHEMA_NAME(t.schema_id) LIKE '{model}[_]%');\n"))
    if tracked_n != str(nt * copies):
        raise r.Setup(f"tracked {tracked_n} of {nt * copies} tables; CT: {grep1(ct_out, '(?i)error', 400)}")
    r.log(f"tracking: {nt * copies - len(keyless)} change tracking, {len(keyless)} CDC")
    try:
        r.src(f"BACKUP DATABASE [{name}] TO DISK = '{bak}' WITH INIT, COMPRESSION;\n", "master")
        r.log(f"backup: {bak}")
    except Exception as e:  # noqa: BLE001
        r.log(f"backup failed: {grep1(output_of(e), 'Msg', 300)}")


def pipeline_and_loads(r, wl: dict, model: str, copies: int, objects: str, src_rows: list) -> None:
    """The one pipeline over every table, the first load timed until each destination table has its source's row count,
    then one change per copy."""
    total, name = len(src_rows), r.db.name
    objs = []
    if objects == "schema":
        for i in range(1, copies + 1):
            s = copy_name(model, i)
            d = f"{r.schema}_{s}"
            r.extra_schemas.append(f"{r.catalog}.{d}")   # kept and deleted with the run
            r.create_schema(d)
            objs.append({"schema": {"source_catalog": name, "source_schema": s, "destination_catalog": r.catalog,
                                    "destination_schema": d}})
    else:
        for st, _n in src_rows:
            s, t = st.split(".", 1)
            objs.append({"table": {"source_catalog": name, "source_schema": s, "source_table": t,
                                   "destination_catalog": r.catalog, "destination_schema": r.schema,
                                   "destination_table": f"{t}_{s.rsplit('_', 1)[-1]}"}})
    if not r.pipelines_create(objs, soft=True):
        r.observe("pipeline-create", f"refused with {total} tables ({objects} objects): {r.create_err}")
        return   # the shell ended here too, without a report
    r.observe("pipeline-create", f"accepted: {total} tables in "
              f"{f'{copies} schema objects' if objects == 'schema' else f'{total} table objects'}")

    def dest(st: str) -> str:
        s, t = st.split(".", 1)
        if objects == "schema":
            return f"`{r.catalog}`.{r.schema}_{s}.{t}"
        return f"{r.t}.{t}_{s.rsplit('_', 1)[-1]}"

    def matched() -> str:
        q = " UNION ALL ".join(f"SELECT '{st}' AS t, {n} AS want, (SELECT COUNT(*) FROM {dest(st)}) AS got"
                               for st, n in src_rows)
        return r.q_or(f"SELECT SUM(CASE WHEN want = got THEN 1 ELSE 0 END) FROM ({q})").strip()

    # the first load: updates until every table has its source's rows (up to 12 rounds)
    t0 = int(r.clock())
    m, rnd, errs = "0", 0, []
    for rnd in range(1, 13):
        r.update(fp_tables=[])
        errs += r.errs
        m = matched()
        r.log(f"round {rnd}: {m} of {total} tables match the source after {int(r.clock()) - t0}s")
        if m == str(total):
            break
    elapsed = int(r.clock()) - t0
    r.metric("tables", total)
    r.metric("first_load_s", elapsed)
    r.metric("first_load_updates", rnd)
    r.metric("s_per_table", round(elapsed / total, 2))
    r.conf.update({"model": model, "sf": wl["WL_SCALE"], "copies": str(copies), "objects": objects})
    if r.e.get("DISK_MBPS"):
        r.conf["disk_mbps"] = r.e["DISK_MBPS"]
    errs_all = sorted({x for x in errs if x})
    seen = errs_text(errs_all)
    if m == str(total):
        r.claim("first-load-complete", "PASS", f"{m} tables at their source row counts after {elapsed}s ({rnd} update "
                f"rounds); errors seen: {seen}")
    else:
        r.claim("first-load-complete", "FAIL", f"{m} of {total} tables match after {elapsed}s; errors: {seen}")
    if any("REINITIALIZATION" in x for x in errs_all):
        r.observe("reinitialization-timeout", "INGESTION_GATEWAY_OPERATION_TIMEOUT.REINITIALIZATION seen")
    else:
        r.observe("reinitialization-timeout", "not seen")

    # then one change per copy: a column that isn't in the key, set to itself (change tracking and CDC still record it)
    first = wl["WL_TABLES"].split()[0]
    col = re.sub(r"\s", "", ask(
        r, f"SET NOCOUNT ON; SELECT TOP 1 c.name FROM sys.columns c WHERE c.object_id = OBJECT_ID('{copy_name(model, 1)}."
           f"{first}') AND c.column_id NOT IN (SELECT ic.column_id FROM sys.index_columns ic JOIN sys.indexes i ON i.object_id "
           "= ic.object_id AND i.index_id = ic.index_id WHERE i.is_primary_key = 1 AND ic.object_id = c.object_id) ORDER BY "
           "c.column_id;\n"))

    def ver(st: str) -> str:
        return re.sub(r"\s", "", r.q_or(f"SELECT MAX(version) FROM (DESCRIBE HISTORY {dest(st)})"))

    first_copy, last_copy = f"{copy_name(model, 1)}.{first}", f"{copy_name(model, copies)}.{first}"
    a0, z0 = ver(first_copy), ver(last_copy)
    quiet(r, "".join(f"UPDATE TOP (1) {copy_name(model, i)}.{first} SET {col} = {col};\n" for i in range(1, copies + 1)))
    tc = int(r.clock())
    a1, z1 = a0, z0
    for _ in range(4):   # with hundreds of tables the gateway takes longer to go round them all
        r.sleep(r.wait)
        r.update(fp_tables=[])
        a1, z1 = ver(first_copy), ver(last_copy)
        if num(a1) > num(a0) and num(z1) > num(z0):
            break
    took = int(r.clock()) - tc
    r.observe("change-latency", f"both changes in the destination after {took}s (or not, see below)")
    r.metric("change_latency_s", took)
    if num(a1) > num(a0) and num(z1) > num(z0):
        r.claim("changes-arrive", "PASS", f"an update in the first and the last copy reached the destination (versions "
                f"{a0} -> {a1}, {z0} -> {z1})")
    else:
        r.claim("changes-arrive", "FAIL", f"destination versions {a0} -> {a1} (first copy), {z0} -> {z1} (last copy); "
                f"errors: {errs_text(r.errs)}")
    r.result_md(f"sqlserver-scale ({copies} x {model}, {objects} objects)")
