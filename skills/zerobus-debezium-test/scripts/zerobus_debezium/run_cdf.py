"""run_cdf: CockroachDB's own changefeed, no Debezium and no Zerobus. One changefeed a table writes its changes as JSON
files into a folder of the slot database's (lfc-slot files: nodelocal on the VM); this machine copies each new file
into the route's Volume (lfc_source_contract.relay: for a workspace that can't reach the host's object storage, or a
test that has none) and lands it into the route's own change log (lfc_change_source.land.changefeed: COPY INTO). The snapshot comes the same way: each table's EXPORT INTO PARQUET as
of the changefeeds' cursor (crdb_export) into the same folder, copied into the Volume and read as files
(lfc_change_source.intake.files), every table's position the cursor; --snap remote_query or qbc reads it through
--connection instead, as the other routes do. Then FlowThrough silver rounds over the snapshot and the log (route), the
log read as a changefeed's (positions the HLC; caught up and each round's position from the RESOLVED marks).

    python -m zerobus_debezium.run_cdf --profile <p> [--catalog <c>] --schema <s> --engine cockroachdb \\
        --slot-host <vm> --slot-name rt-crdb --database lfc --source-schema tpcc --tables warehouse,district,history \\
        --connection <uc connection> [--capture] [--verify] [--dashboard]
    python -m zerobus_debezium.run_cdf --profile <p> --schema <s> --engine cockroachdb --slot-name rt-crdb \\
        --classic-cluster <name> --database tpcc --source-schema public --tables warehouse,district \\
        --source-catalog /Volumes/<c>/<s>/io/cockroachdb/catalog/tpcc.public.json   # on a classic cluster's driver:
        # lfc-source-classic; the changefeeds write into its Volume, read there (no relay)
    python -m zerobus_debezium.run_cdf --cleanup --profile <p> [--catalog <c>] --schema <s> --engine cockroachdb \\
        --slot-host <vm> --slot-name rt-crdb [--snap <method>]   # remove what that producer made

It keeps what it made until --cleanup removes the changefeeds and their folder on the VM, and in the workspace the
dashboard on its silver schema, the snapshot and silver schemas, and its folder in the Volume (--with-schema: the
route's schema too, with its change log). --connection stays.
"""
from __future__ import annotations

import argparse
import platform
import os
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_change_source import intake, land  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_source_contract import relay  # noqa: E402
from lfc_source_contract.slot import Slot  # noqa: E402

from zerobus_debezium import crdb_export, destination, perf, remote_schema, route  # noqa: E402
from zerobus_debezium.crdb_export import ident, lit  # noqa: E402

SNAP = "_snapshot"   # the export's folder beside the tables' changefeed folders (no table's name starts with _)


def changefeed_sql(database: str, schema: str, table: str, uri: str, cursor: str, resolved_s: int) -> str:
    """One table's changefeed into uri: JSON lines with the row after and before (diff, for the replay snapshot's
    before images), the change's HLC (updated), a RESOLVED mark every resolved_s, from cursor on (no initial scan:
    the snapshot is read on its own)."""
    every = lit(f"{int(resolved_s)}s")
    return (f"CREATE CHANGEFEED FOR TABLE {ident(database)}.{ident(schema)}.{ident(table)} INTO {lit(uri)} WITH "
            f"format = 'json', updated, diff, resolved = {every}, min_checkpoint_frequency = {every}, "
            f"initial_scan = 'no', cursor = {lit(cursor)};")


def key_order(slot: Slot, database: str, schema: str, tables: list) -> dict:
    """{table: its primary key's columns in the key's order}: the order of a changefeed's key array (a keyless
    table's is its hidden rowid)."""
    out = slot.sql(f"SELECT tc.table_name, k.column_name FROM {ident(database)}.information_schema.table_constraints tc "
                   f"JOIN {ident(database)}.information_schema.key_column_usage k ON k.constraint_name = "
                   "tc.constraint_name AND k.table_schema = tc.table_schema AND k.table_name = tc.table_name WHERE "
                   f"tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = {lit(schema)} "
                   "ORDER BY tc.table_name, k.ordinal_position;\n", database)
    got: dict = {}
    for ln in out.splitlines()[1:]:   # tsv with a header
        if "\t" in ln:
            t, c = ln.split("\t", 1)
            got.setdefault(t, []).append(c)
    return {t: got.get(t) or ["rowid"] for t in tables}


def jobs_of(slot: Slot, uri: str) -> list:
    """The ids of the changefeed jobs writing under uri, not finished."""
    out = slot.sql(f"SELECT job_id FROM [SHOW CHANGEFEED JOBS] WHERE sink_uri LIKE {lit(uri + '/%')} AND status NOT IN "
                   "('canceled', 'failed', 'succeeded');\n")
    return [x.strip() for x in out.splitlines()[1:] if x.strip().isdigit()]


def cancel(slot: Slot, uri: str) -> int:
    ids = jobs_of(slot, uri)
    if ids:
        slot.sql(f"CANCEL JOBS VALUES {', '.join(f'({i})' for i in ids)};\n")
    return len(ids)


def running(slot: Slot, ids: list) -> bool:
    out = slot.sql(f"SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE job_id IN ({', '.join(ids)}) AND "
                   "status = 'running';\n")
    return out.splitlines()[-1].strip() == str(len(ids))


class Lander:
    """A pass's new files landed into the log: one COPY INTO for every table with a new file (land.changefeeds;
    every table has one each pass, its RESOLVED mark), each file's table from its folder."""

    def __init__(self, wh, root: str, log: str, dests: dict, keys: dict, name: str):
        self.wh, self.root, self.log, self.dests, self.keys, self.name = wh, root, log, dests, keys, name
        self.rows = 0

    def __call__(self, paths: list) -> None:
        tables = sorted({p.split("/", 1)[0] for p in paths} & set(self.dests))
        n = land.changefeeds(self.wh, self.root, self.log, {t: (self.dests[t], self.keys[t]) for t in tables}, self.name)
        self.rows += n or 0


def export(slot: Slot, database: str, schema: str, tables: list, uri: str, cursor: str) -> int:
    """Each table's rows as of cursor into uri/_snapshot/<table> (crdb_export): how many tables."""
    q = crdb_export.statements(slot.sql(crdb_export.columns_sql(database, schema)), database, schema,
                               lambda t: f"{uri}/{SNAP}/{t}", cursor)
    missing = [t for t in tables if t not in q]
    if missing:
        raise RuntimeError(f"no columns to export for {missing}")
    for t in tables:   # one a call: CockroachDB runs a batch as one transaction
        slot.sql(q[t])
    return len(tables)


def file_snapshot(r, cp, slot: Slot, box: str, cursor: str, wait_s: int = 1800, sleep=time.sleep):
    """route.Route.rounds' snapshot: once the relay has copied the export, each table's files into the snapshot
    schema, typed by the source's columns (route.columns_read: --source-catalog, else --connection), its position the
    cursor."""
    def take(dests: dict) -> dict:
        t0 = time.time()
        want = {p for p, _, _ in slot.files_ls(box) if p.startswith(SNAP + "/")}
        while not want <= cp.sent:
            if time.time() - t0 > wait_s:
                raise RuntimeError(f"the export's files not copied after {wait_s} s: {len(want - cp.sent)} left")
            sleep(2)
        copied = time.time() - t0
        r.export_copy_s = round(time.time() - getattr(cp, "started", t0), 1)   # the relay's start to the last file in
        cols = r.columns_read(set(dests))   # --source-catalog's file, else through --connection
        r.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(r.catalog, r.names['snap'])}")
        tables, rows = {}, {}
        for t in dests:
            target = destination.q(r.catalog, r.names["snap"], t)
            typed = remote_schema.stored(cols[t])
            got = intake.files(r.wh, f"{r.files_root}/{SNAP}/{t}", "parquet", target, typed)
            tables[t], rows[t] = target, got["rows"]
        seen = "listed in the Volume after" if getattr(slot, "in_volume", False) else "copied in"
        took = {"files": f"{len(tables)} table(s): the export as of {cursor} ({len(want)} file(s) {seen} "
                         f"{copied:.0f} s), read in {time.time() - t0 - copied:.0f} s"}
        return {"tables": tables, "rows": rows, "took": took, "seconds": round(time.time() - t0, 1),
                "at": {t: Position("hlc", cursor) for t in dests}}
    return take


def copy_text(st: dict, in_place: bool = False) -> str:
    """A lane group's copy (relay.stats) as text: files, MB, and the seconds and MB/s off the host and into the Volume
    (in place: files and MB only, nothing copied)."""
    head = f"{st['files']} file(s), {st['bytes'] / 1e6:.1f} MB"
    if in_place:
        return head
    return (f"{head}: off the VM {st['get_s']} s ({st['get_mb_s']} MB/s), "
            f"into the Volume {st['put_s']} s ({st['put_mb_s']} MB/s)")


def record_copy(r, a, exp: dict, chg: dict, lanes: int) -> None:
    """The relay's copy times and sizes as a perf record (zerobus_debezium.perf: --perf-dir or LFC_PERF_DIR)."""
    metrics = {f"{g}_{k}": v for g, st in (("export", exp), ("changes", chg)) for k, v in st.items() if v is not None}
    if getattr(r, "export_copy_s", None):
        metrics["export_copy_wall_s"] = r.export_copy_s
    rec = {"run_id": f"relay-{r.names['name']}-{a.schema}-{int(time.time())}", "date": time.strftime("%Y-%m-%d"),
           "scenario": "relay-copy-vm-to-volume",
           "config": {"engine": a.engine, "copier": platform.node(), "copier_os": platform.system(),
                      "slot": a.slot_name, "workspace": r.api.host, "tables": len(r.tables), "lanes": lanes,
                      "batch_bytes": relay.BATCH_BYTES, "lanes_at_once": relay.LANES, "snapshot": r.how},
           "metrics": metrics}
    if perf.write(rec, a.perf_dir):
        print(f"performance record {rec['run_id']} written", file=sys.stderr)


def main(argv=None) -> int:
    sys.stdout.reconfigure(line_buffering=True)   # each claim as it's made, piped or redirected too
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    route.add_args(ap)
    ap.add_argument("--resolved-s", type=int, default=10, help="each changefeed's RESOLVED mark every this many s")
    ap.add_argument("--copy-every-s", type=float, default=5, help="new files copied and landed every this many s")
    ap.add_argument("--perf-dir", help="a perf/runs folder with record.sh one level up (else LFC_PERF_DIR): the relay's "
                                       "copy times and sizes recorded there (zerobus_debezium.perf)")
    a = ap.parse_args(argv)
    route.stop_on_term()
    if a.engine != "cockroachdb":
        raise SystemExit("run_cdf: --engine cockroachdb (a changefeed is CockroachDB's)")
    r = route.Route(a, "cdf", "run_cdf")
    r.seq, r.lag = "hlc", route.resolved_lag_s
    r.before_images = True   # every changefeed here has diff: a keyless table kept by its whole row, as on the others
    if not a.snap:   # the export at the cursor, not a replay read
        r.how = "files"
    n = r.names
    box = f"{n['name']}-{a.schema.replace('_', '-')}"   # the VM folder: this producer's, in this schema
    uri = f"nodelocal://self/{box}"
    slot = r.slot()   # on --slot-host (ssh), or --classic-cluster's driver (its files in a Volume: no relay)
    if a.cleanup:
        if a.slot_host or a.classic_cluster:
            try:
                print(f"cleanup: {cancel(slot, uri)} changefeed(s) canceled; {slot.files_rm(box)} on "
                      f"{r.source_host}", file=sys.stderr)
            except (RuntimeError, OSError) as x:
                print(f"cleanup: {r.source_host}: {x}", file=sys.stderr)
            finally:
                r.close_slot()
        return r.cleanup(folders=[n["folder"]])
    r.prepare()
    wh = r.wh
    r.log = destination.q(r.catalog, a.schema, "cdc_log")   # the route's own log, landed rows (no Zerobus grants)
    wh.sql(f"CREATE SCHEMA IF NOT EXISTS {destination.q(r.catalog, a.schema)}")
    land.ensure_log(wh, r.log)
    wh.sql(f"CREATE VOLUME IF NOT EXISTS {destination.q(r.catalog, a.schema, a.volume)}")
    r.configure()
    keys = key_order(slot, a.database, a.source_schema, r.tables)
    dests = {t: f"{n['prefix']}.{a.source_schema}.{t}" for t in r.tables}
    stop, ids, loop = threading.Event(), [], None
    try:
        cancel(slot, uri)   # a rerun's: one changefeed a table
        print(f"{slot.files_rm(box)}; changefeed folder {slot.files_path(box)} on {r.source_host}", file=sys.stderr)
        # where the files are read: the Volume folder the database writes into (classic), else the relay's copy
        r.files_root = slot.files_path(box) if getattr(slot, "in_volume", False) else n["folder"]
        cursor = slot.sql("SELECT cluster_logical_timestamp();\n").splitlines()[-1].strip()
        t0 = time.time()
        for t in r.tables:
            out = slot.sql(changefeed_sql(a.database, a.source_schema, t, f"{uri}/{t}", cursor, a.resolved_s))
            ids.append(next(x.strip() for x in out.splitlines()[1:] if x.strip().isdigit()))
        r.started("start", True)
        r.claim("streaming", True, f"{len(ids)} changefeed(s) from {cursor} into {uri} on {r.source_host} "
                                   f"({int(time.time() - t0)} s)")
        if r.how == "files":
            t0 = time.time()
            r.claim("export", True, f"{export(slot, a.database, a.source_schema, r.tables, uri, cursor)} table(s) "
                                    f"exported as of {cursor} into {uri}/{SNAP} ({int(time.time() - t0)} s)")
        # a lane a table's changefeed (its order kept: RESOLVED after its files) and a lane a table's export (no order)
        cp = relay.from_slot(slot, box, lambda p, data: r.api.upload(f"{n['folder']}/{p}", data),
                             lane=lambda p: "/".join(p.split("/", 2)[:2]) if p.startswith(SNAP + "/") else p.split("/", 1)[0])
        lander = Lander(wh, r.files_root, r.log, dests, keys, n["prefix"])
        loop = threading.Thread(target=cp.follow, args=(stop, a.copy_every_s), kwargs={"then": lander}, daemon=True)
        cp.started = time.time()
        loop.start()
        r.rounds(None, alive=lambda: running(slot, ids) and loop.is_alive(),
                 snapshot=file_snapshot(r, cp, slot, box, cursor) if r.how == "files" else None)
        exp, chg = (relay.stats(cp.lanes, lambda k: k.startswith(SNAP)), relay.stats(cp.lanes, lambda k: not k.startswith(SNAP)))
        inp = getattr(slot, "in_volume", False)
        how = f"listed in place in {r.files_root}" if inp else \
            f"through {platform.node() or 'this machine'} into {r.files_root}"
        r.claim("copied", not cp.last_error, f"{how}: "
                f"the export {copy_text(exp, inp)}" + (f", {r.export_copy_s} s from the relay's start to its last file"
                                                       if getattr(r, "export_copy_s", None) else "") +
                f"; the changes {copy_text(chg, inp)}; {lander.rows} row(s) landed" +
                (f"; last error {cp.last_error}" if cp.last_error else ""))
        if not inp:   # a copy to measure (in place: none)
            record_copy(r, a, exp, chg, len(cp.lanes))
    except Exception as x:  # noqa: BLE001 -- recorded as a failed claim; the changefeeds are stopped below
        r.claim("error", False, f"{type(x).__name__}: {str(x)[:500]}")
    finally:
        if not a.keep_running:
            stop.set()
            if loop:
                loop.join(120)
            try:
                r.claim("stop", True, f"{cancel(slot, uri)} changefeed(s) canceled (their files stay until --cleanup)")
            except Exception as x:  # noqa: BLE001
                print(f"cleanup: {n['name']}: {x}", file=sys.stderr)
        r.close_slot()
    return r.report()


if __name__ == "__main__":
    sys.exit(main())
