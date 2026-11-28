"""live_checkpoint_cost.py: does a checkpoint's cost follow the changes or the table's size? Two probes, small tables
with small files standing in for big ones (the ratio of files touched to files is what carries over; the time per
byte is linear). Not an offline test.

1. clone: a MERGE table's checkpoint as an incremental DEEP CLONE into one kept target, not a new copy each time.
   Cells: size (ROWS, 10 x ROWS) x changed keys (scattered over every file, or one contiguous range) x deletion
   vectors (on, off). Each: build, clone, MERGE the same CHANGED keys, clone again; the second clone's copied
   files/bytes against the table's, and the clone equal to the table (count, SUM(hash(*))).
   Predicted: deletion vectors on, or the keys contiguous, copy about the same bytes at both sizes; off and
   scattered, about the whole table. Result 2026-11-28: contiguous 2 files at both sizes; scattered the whole
   table with deletion vectors on too (findings: deep-clone-copies-touched-files).
2. compact: a view's log cut to each key's last change, against a whole-table checkpoint. Workloads: hot (HOT keys,
   EACH events each, some last ones deletes) and spread (HOT x EACH keys once). Each: the view's rows and the bytes
   it reads, before and after the compaction.
   Predicted: hot: the log falls EACH-fold, the view reads less, its rows are the same; spread: nothing to cut.
   Result 2026-11-28: as predicted (findings: log-compaction-follows-changed-keys).

    PROFILE=<p> WAREHOUSE=<id> CATALOG=<c> [SCHEMA=<scratch>] [ROWS=2000000] [CHANGED=10000] [ROWS_PER_FILE=100000]
    [ONLY=clone|compact] python3 -I live_checkpoint_cost.py
"""
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_change_source._rest import Rest, target_catalog  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_log_silver import silver  # noqa: E402

api = Rest.connect(os.environ["PROFILE"])
CAT, SCH = target_catalog(api, os.environ.get("CATALOG")), os.environ.get("SCHEMA", "lfc_log_silver_checkpoint_cost")
S = f"`{CAT}`.`{SCH}`"
ROWS, CHANGED = int(os.environ.get("ROWS", "2000000")), int(os.environ.get("CHANGED", "10000"))
ROWS_PER_FILE = int(os.environ.get("ROWS_PER_FILE", "100000"))
HOT, EACH = 1_000, 100
ONLY = os.environ.get("ONLY")
wh = Warehouse(os.environ["WAREHOUSE"], api)
q = lambda s: wh.sql(s).collect()  # noqa: E731
q(f"CREATE SCHEMA IF NOT EXISTS {S}")
ok, results = True, {"clone": [], "compact": []}


def props(dv: bool) -> str:
    # no write or compaction step of Delta's own merging the files meanwhile (their count is set in probe_clone)
    return (f"TBLPROPERTIES ('delta.enableDeletionVectors' = '{str(dv).lower()}', "
            "'delta.autoOptimize.optimizeWrite' = 'false', 'delta.autoOptimize.autoCompact' = 'false')")


def detail(t: str) -> dict:
    r = q(f"DESCRIBE DETAIL {t}")[0].asDict()
    return {"files": r["numFiles"], "bytes": r["sizeInBytes"]}


def fingerprint(t: str) -> tuple:
    r = q(f"SELECT count(*) AS n, coalesce(sum(hash(*)), 0) AS h FROM {t}")[0]
    return r[0], r[1]


def clone(src: str, dst: str) -> dict:
    r = q(f"CREATE OR REPLACE TABLE {dst} DEEP CLONE {src}")
    return r[0].asDict() if r else {}


def last_op(t: str) -> dict:
    m = q(f"DESCRIBE HISTORY {t} LIMIT 1")[0].asDict().get("operationMetrics") or {}
    return m if isinstance(m, dict) else json.loads(m)


def probe_clone(rows: int, scattered: bool, dv: bool) -> dict:
    name = f"c_{rows // 1000}k_{'scat' if scattered else 'range'}_{'dv' if dv else 'nodv'}"
    src, dst = f"{S}.`{name}`", f"{S}.`{name}__ck`"
    q(f"DROP TABLE IF EXISTS {dst}")
    # the same file size at every table size: ROWS_PER_FILE contiguous ids a file, one range partition each (a
    # warehouse ignores delta.targetFileSize and REPARTITION hints here; range's numPartitions is kept as files)
    q(f"CREATE OR REPLACE TABLE {src} {props(dv)} AS SELECT id, sha2(CAST(id AS STRING), 256) AS pad, 0 AS v "
      f"FROM range(0, {rows}, 1, {max(1, rows // ROWS_PER_FILE)})")
    first = clone(src, dst)
    step = rows // CHANGED if scattered else 1
    q(f"MERGE INTO {src} t USING (SELECT id * {step} AS id FROM range({CHANGED})) c ON t.id = c.id "
      "WHEN MATCHED THEN UPDATE SET t.v = t.v + 1")
    merge = last_op(src)
    t0 = time.time()
    again = clone(src, dst)
    secs = time.time() - t0
    same = fingerprint(src) == fingerprint(dst)
    out = {"cell": name, "rows": rows, "table": detail(src), "first_clone": first, "merge": {
        k: merge.get(k) for k in ("numTargetFilesAdded", "numTargetFilesRemoved", "numTargetDeletionVectorsAdded",
                                  "numTargetBytesAdded", "numTargetBytesRemoved")}, "second_clone": again,
           "second_clone_s": round(secs, 1), "equal": same}
    print(json.dumps(out, default=str))
    return out


def ev(dest: str, op: str, idx: str, name: str, seq: str) -> str:
    """One event per range row: key id = idx, after {id, name}, ts_ns = seq (SQL expressions)."""
    after = "CAST(NULL AS STRUCT<id: BIGINT, name: STRING>)" if op == "delete" else f"named_struct('id', {idx}, 'name', {name})"
    return (f"SELECT '{dest}' AS destination, '{op}' AS operation, to_variant_object(named_struct('id', {idx})) AS key, "
            f"to_variant_object(named_struct('after', {after}, 'ts_ns', {seq})) AS value")


def probe_compact(kind: str) -> dict:
    log, snap, dest = f"{S}.`log_{kind}`", f"{S}.`snap_{kind}`", f"my1.s.{kind}"
    n = HOT * EACH
    q(f"CREATE OR REPLACE TABLE {snap} AS SELECT id, concat('s', id) AS name FROM range({n})")
    q(f"CREATE OR REPLACE TABLE {log} (destination STRING, operation STRING, key VARIANT, value VARIANT)")
    if kind == "hot":   # HOT keys, EACH updates each in order; the last event of the first 10 keys a delete
        q(f"INSERT INTO {log} " + ev(dest, "update", f"id % {HOT}", "concat('u', id)", "100 + id")
          + f" FROM range({n})")
        q(f"INSERT INTO {log} " + ev(dest, "delete", "id", "NULL", f"100 + {n} + id") + " FROM range(10)")
    else:               # every key once
        q(f"INSERT INTO {log} " + ev(dest, "update", "id", "concat('u', id)", "100 + id") + f" FROM range({n})")
    src = CdcLog("my1", log, kind, dest, ["id"], {"id": "BIGINT", "name": "STRING"}, seq="ts_ns")
    t = silver.Table(src, "view", snapshot_table=snap, position=Position("ts_ns", "50"))
    view = f"{S}.`{kind}`"
    silver.views(wh, {kind: t}, S)

    def measure(tag: str) -> dict:
        r = wh.sql(f"SELECT count(*) AS n, coalesce(sum(hash(*)), 0) AS h FROM {view} WHERE '{tag}' = '{tag}'")
        m = wh.phases([r.statement_id]).get(r.statement_id, {})
        row = r.collect()[0]
        return {"rows": row[0], "hash": row[1], "log_rows": q(f"SELECT count(*) FROM {log}")[0][0],
                "log": detail(log), "view_read_bytes": m.get("read_bytes"), "view_execute_s": m.get("execute_s")}

    before = measure(f"before{time.time()}")
    # the compaction: each key's last change (a delete kept as one), one rewrite of the log; snapshots untouched
    q(f"INSERT OVERWRITE {log} SELECT destination, operation, key, value FROM {log} QUALIFY ROW_NUMBER() OVER "
      "(PARTITION BY destination, to_json(key) ORDER BY value:ts_ns::BIGINT DESC) = 1")
    rewrite = last_op(log)
    after = measure(f"after{time.time()}")
    out = {"workload": kind, "before": before, "after": after, "rewrite_bytes": rewrite.get("numOutputBytes"),
           "snapshot": detail(snap), "equal": (before["rows"], before["hash"]) == (after["rows"], after["hash"])}
    print(json.dumps(out, default=str))
    return out


if ONLY in (None, "clone"):
    for rows in (ROWS, ROWS * 10):
        for scattered in (True, False):
            for dv in (True, False):
                r = probe_clone(rows, scattered, dv)
                results["clone"].append(r)
                ok &= r["equal"]
if ONLY in (None, "compact"):
    for kind in ("hot", "spread"):
        r = probe_compact(kind)
        results["compact"].append(r)
        ok &= r["equal"]
path = os.environ.get("OUT", "/tmp/checkpoint_cost.json")
with open(path, "w") as f:
    json.dump(results, f, indent=1, default=str)
print("wrote", path)
print("ALL OK" if ok else "MISMATCH")
sys.exit(0 if ok else 1)
