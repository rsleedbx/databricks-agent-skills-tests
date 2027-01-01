"""snapshot_export: a run's snapshot exported from each source as of T (Parquet, CSV or an object store), uploaded
to the run's volume, and the reload of a source from its files."""

from __future__ import annotations

import io
import os
import shlex
import sys
import tarfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-change-source"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from zerobus_debezium import crdb_export, harness_run, host_reads, settings, snapshot_tables, source  # noqa: E402

# --- the snapshot as of T: EXPORT INTO PARQUET, AS OF SYSTEM TIME, copied off the VM ----------------------------------
@tracing.traced()
def export_snapshot(v: harness_run.Vm) -> None:
    """Every table of every source as of its T in silver's layout, <table>/<destination prefix>/: --snap files into
    <work>/snap/ (nodelocal on the node, copied off the VM), --snap object_store straight to <snap-store>/<run
    schema>/ (the external connection's bucket; the Volume over it comes later). DECIMAL goes out as STRING: v25.4.13
    writes DECIMAL as BYTE_ARRAY filled with the number's text."""
    t0, store = time.time(), harness_run.object_store(v)
    if v.s.snap in settings.REPLAY_SNAPS:   # read later through the connection, after the change capture (replay)
        v.snap_s = 0
        return
    if v.s.engine in harness_run.EXPORT_PY:   # once Debezium streams (export_csv)
        return
    if v.s.engine in ("postgres", "yugabytedb"):   # COPY ... CSV now (YugabyteDB's as of T): nothing writes yet
        try:
            host_reads.pg_export(v)
        except (RuntimeError, OSError) as x:
            raise harness_run.Stop(f"COPY in {v.db.database} failed: {str(x)[:200]}") from None
        v.use(1)
        v.snap_s = int(time.time() - t0)
        return
    if store:
        make_store(v)
    for db in v.dbs:
        v.use(db.i)
        # numeric and time as text (crdb_export: the DECIMAL bug, TIME(MICROS)); the snapshot reader casts them back
        cols = v.src(crdb_export.columns_sql(db.database, "public", leave_out=("audit",)))
        stmts = list(crdb_export.statements(
            cols, db.database, "public", lambda t, i=db.i: f"{store}/{t}/{v.destp[i]}" if store else
            f"nodelocal://self/snap/{i}/{t}", db.t_hlc).values())
        if len(stmts) != len(v.tables):
            raise harness_run.Stop(f"column lists for EXPORT in {db.database}: {len(stmts)} of {len(v.tables)}")
        v.exported |= bool(store)   # from here, the bucket may hold this run's files
        try:
            v.src("".join(stmts))
        except (RuntimeError, OSError) as x:
            raise harness_run.Stop(f"EXPORT in {db.database} failed: {str(x)[:200]}") from None
    v.use(1)
    if store:
        v.snap_s = int(time.time() - t0)
        return
    raw = v.go(f"{v.P} exec {v.n.source} sh -c 'mkdir -p /cockroach/cockroach-data/extern/snap && "
               f"tar -C /cockroach/cockroach-data/extern/snap -cf - . | base64 -w0'")
    snap = v.file("snap")
    with tarfile.open(fileobj=io.BytesIO(__import__("base64").b64decode(raw))) as tf:
        for m in tf.getmembers():
            p = m.name.lstrip("./").split("/")
            if not m.isfile() or len(p) != 3:
                continue
            i, t, f = int(p[0]), p[1], p[2]
            d = os.path.join(snap, t, v.destp[i])
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f), "wb") as out:
                out.write(tf.extractfile(m).read())
    v.snap_s = int(time.time() - t0)


@tracing.traced()
def export_csv(v: harness_run.Vm, dbs: list | None = None, into: str = "snap") -> None:
    """EXPORT_PY's --snap files: every table of every source by export.py (lfc-source-datagen, through fill's driver
    and login: source.Run.export_command), one CSV a table in <work>/snap/<table>/<destination prefix>/, once Debezium
    streams and before round 1 (Informix's T is 0: a change made while it reads replays over it; the others' T, Db2's
    synch point, SQL Server's LSN, Oracle's SCN, MySQL's binlog position, comes before it and nothing has written
    since); the rows at T for the history check are make_source's, read before (nothing wrote since). dbs, into:
    those sources only, into <work>/<into>/ (a reload's files)."""
    t0 = time.time()
    for db in v.dbs if dbs is None else dbs:
        out = f"{v.rd}/{into}/{db.i}"
        try:
            v.go(v.r.export_command(db, v.tables, out))
        except (RuntimeError, OSError) as x:
            raise harness_run.Stop(f"export in {db.database} failed: {str(x)[-300:]}") from None
        raw = v.go(f"tar -C {out} -cf - . | base64 -w0")
        with tarfile.open(fileobj=io.BytesIO(__import__("base64").b64decode(raw))) as tf:
            for m in tf.getmembers():
                f = os.path.basename(m.name)
                if not m.isfile() or not f.endswith(".csv"):
                    continue
                d = os.path.join(v.file(into), f[:-4], v.destp[db.i])
                os.makedirs(d, exist_ok=True)
                with open(os.path.join(d, f), "wb") as fh:
                    fh.write(tf.extractfile(m).read())
    if into == "snap":
        v.snap_s = int(time.time() - t0)


def make_store(v: harness_run.Vm) -> None:
    """The source's external connection STORE from --snap-store-file, read on the VM: the URI and its credential go
    from the file into the database on stdin, never on a command line or here. What the database says goes to stderr
    (a failure's reason), any URI in it cut at its '?'."""
    f = shlex.quote(v.s.snap_store_file)
    try:
        v.go(f"set -o pipefail; test -r {f} || {{ echo 'no readable {v.s.snap_store_file} on the VM' >&2; exit 3; }}; "
             f"[ \"$(tr -d '\\r' < {f} | grep -c .)\" = 1 ] && head -n1 {f} | tr -d '\\r' | "
             f"grep -qE \"^(azure-blob|s3|gs)://[^' ]+$\" "
             f"|| {{ echo 'not one line holding an azure-blob://, s3:// or gs:// URI (no quotes or spaces)' >&2; "
             f"exit 3; }}; {{ printf \"CREATE EXTERNAL CONNECTION {harness_run.STORE} AS '\"; head -n1 {f} | tr -d '\\r\\n'; "
             f"printf \"';\\n\"; }} | {v.r.client()} 2>&1 | sed -E 's/[?][^ ]*/?.../g' >&2")
    except (RuntimeError, OSError) as x:
        raise harness_run.Stop(f"--snap-store-file: {str(x)[:300]}") from None


@tracing.traced()
def snapshot_phase(v: harness_run.Vm) -> None:
    s, n = v.s, v.n
    store, rq = harness_run.object_store(v), s.snap in settings.REPLAY_SNAPS
    v.wh.sql(f"CREATE {'EXTERNAL ' if store else ''}VOLUME {v.T}.{n.volume}"
             + (f" LOCATION '{harness_run.snap_location(v)}'" if store else "")
             + (" COMMENT 'Snapshot lists of the run (_sources.yaml, _snapshot.tsv)'" if rq else
                " COMMENT 'Snapshot as of T, one folder per source table, then one per source'"))
    v.link(f"volume {s.catalog}.{n.schema}.{n.volume}" + (f" (external: {harness_run.snap_location(v)})" if store else ""),
           f"{v.api.host}/explore/data/volumes/{s.catalog}/{n.schema}/{n.volume}")
    if not rq:
        snapshot_files(v, store, "csv" if s.engine in harness_run.CSV_FILES else "parquet")
    snapshot_tables.contract(v, rq)


def upload_files(v: harness_run.Vm, into: str, vol: str, fmt: str) -> dict:
    """The run's <work>/<into>/<table>/<prefix>/*.<fmt> files uploaded to vol/<table>/<prefix>/: {table/prefix: files}."""
    local, snap = {}, v.file(into)
    for root, _, files in os.walk(snap):
        for f in files:
            if f.endswith(f".{fmt}"):
                rel = os.path.relpath(os.path.join(root, f), snap)
                with open(os.path.join(root, f), "rb") as fh:
                    v.upload(f"{vol}/{rel}", fh.read())
                k = "/".join(rel.split("/")[:2])
                local[k] = local.get(k, 0) + 1
    return local


def snapshot_files(v: harness_run.Vm, store: str, fmt: str = "parquet") -> None:
    """The export's files (Parquet; Informix's CSV) in the run's volume (copied there, or listed where the source wrote
    them), counted against the tables with rows: snapshot-in-volume."""
    s = v.s
    t0, local = time.time(), {}
    if store:   # CockroachDB wrote them there: listed through the Files API, then read_files counts them below
        for e in v.api.files(v.vol):
            if e["path"].endswith(".parquet"):
                k = "/".join(e["path"].split("/")[5:7])   # /Volumes/<c>/<s>/<v>/<table>/<prefix>/<file>
                local[k] = local.get(k, 0) + 1
    for k, c in upload_files(v, "snap", v.vol, fmt).items():
        local[k] = local.get(k, 0) + c
    v.up_s = int(time.time() - t0)
    nlocal = sum(local.values())
    nofiles = [f"{t}/{v.destp[i]}" for i in range(1, s.nsrc + 1) for t, k in
               (x.split("\t") for x in v.read(f"counts-{i}.tsv").splitlines())
               if int(k) > 0 and f"{t}/{v.destp[i]}" not in local]
    nvol = int(v.one(f"SELECT COUNT(*) FROM read_files('{v.vol}', format => 'binaryFile', recursiveFileLookup => true, "
                     f"pathGlobFilter => '*.{fmt}')") or 0) if nlocal else 0
    if store:
        how = f"EXPORT INTO PARQUET '{store}/...' ... AS OF SYSTEM TIME, read through an external volume on {harness_run.snap_location(v)}"
    elif s.engine == "informix":
        how = "export.py through informix-driver once Debezium streams: every change it sends replays over the snapshot"
    elif s.engine in harness_run.EXPORT_PY:
        how = f"export.py through {v.r.box.pip} at T ({v.dbs[0].t_hlc}) once Debezium streams, nothing written since"
    elif fmt == "csv":
        how = ("COPY ... CSV in one session after the slot (T), before the producers: nothing written since"
               + (" (under yb_read_time T)" if s.engine == "yugabytedb" else ""))
    else:
        how = "EXPORT INTO PARQUET ... AS OF SYSTEM TIME"
    v.claim("snapshot-in-volume", not nofiles and nvol == nlocal,
            f"the tables as of T ({how}), {nlocal} {fmt} files in {v.vol} "
            f"(snapshot {v.snap_s}s, {'listing' if store else 'upload'} {v.up_s}s)"
            if not nofiles and nvol == nlocal else
            f"tables with rows but no {fmt} file: {' '.join(nofiles[:5]) or 'none'}; files here {nlocal}, "
            f"in the volume {nvol}" + (f" (--snap-store and --snap-location the same folder? {store} read as "
                                      f"{harness_run.snap_location(v)})" if store else ""))


@tracing.traced()
def reload_take(v: harness_run.Vm) -> None:
    """--reload-source i, after round 1's checks (nothing writes between rounds): source i's position now, T', and its
    tables exported as of T' (export_csv) into <volume>/reload/<table>/<prefix>/, to put in after round 2."""
    import dataclasses
    i, t0 = v.s.reload_source, time.time()
    db = dataclasses.replace(v.dbs[i - 1])
    try:
        v.r.position(db)
    except source.Failed as x:
        v.claim("reload-take", False, f"source {i}'s position: {x}")
        raise harness_run.Stop("reload-take", 1) from None
    export_csv(v, [db], "reload")
    files = upload_files(v, "reload", f"{v.vol}/reload", "csv")
    v.reload_db = db
    v.claim("reload-take", bool(files), f"source {i} ({v.destp[i]}) as of T' {db.t_hlc} (T {v.dbs[i - 1].t_hlc}): "
                                        f"{sum(files.values())} csv files in {v.vol}/reload, {int(time.time() - t0)}s")


def store_files(v: harness_run.Vm) -> None:
    """--snap object_store's files removed through the external volume, before its schema goes; with no volume over
    them (the run stopped before it), said to be left. A lookup or delete error: the caller logs it, the rest goes on."""
    if harness_run.has_volume(v):
        v.log(f"cleanup: {v.api.rm_tree(v.vol, keep=True)} snapshot file(s) removed from {harness_run.snap_location(v)}")
    else:
        v.log(f"cleanup: no volume over {harness_run.snap_location(v)}: what EXPORT wrote there, if anything, is left")
