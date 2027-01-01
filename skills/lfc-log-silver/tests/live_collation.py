"""live_collation.py: a case-insensitive source key (SQL Server's _CI_AS) through silver on a warehouse, with and
without its collation (CdcLog.collations): a key's case changed ('abc' then 'ABC'), one created and deleted in
another case, one updated with a trailing space. With it every cell keeps one row a source key, with the source's
newest text; without it, rows the source holds once come out twice. Not an offline test.

    PROFILE=<p> WAREHOUSE=<id> CATALOG=<c> [SCHEMA=<scratch>] python3 -I live_collation.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-log-silver", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from databricks.sdk import WorkspaceClient  # noqa: E402
from lfc_change_source import collation, formats, synth  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_log_silver import silver, silver_round  # noqa: E402

ENGINE = "SQLSERVER"
COLS = [{"name": "k", "type": "string", "primary_key": True}, {"name": "v", "type": "string"}]
SNAP = [{"k": "abc", "v": "x"}, {"k": "ghi", "v": "x"}, {"k": "keep", "v": "x"}]
EVENTS = [(1010, "update", {"k": "ABC", "v": "y"}), (1011, "create", {"k": "Def", "v": "y"}),
          (1020, "delete", {"k": "DEF", "v": "y"}), (1021, "update", {"k": "ghi ", "v": "z"})]
WANT = {("ABC", "y"), ("ghi ", "z"), ("keep", "x")}   # the source's rows: one a key, its newest text
P, CUT = 1000, 1015   # the snapshot's position; round 1 up to CUT, round 2 the rest
METHODS = ("merge", "view", "shared")


def run(wh, cat: str, sch: str, collated: bool) -> dict:
    q = lambda s: wh.sql(s).collect()  # noqa: E731
    S = f"`{cat}`.`{sch}_{'ci' if collated else 'plain'}`"
    q(f"DROP SCHEMA IF EXISTS {S} CASCADE")
    q(f"CREATE SCHEMA {S}")
    log = f"{S}.cdc_log"
    q(f"CREATE TABLE {log} (destination STRING, operation STRING, key VARIANT, value VARIANT)")
    kind = formats.DEBEZIUM[ENGINE]["position"]
    coll = {"k": collation.of("sqlserver", "SQL_Latin1_General_CP1_CI_AS")} if collated else {}
    rows, tables = [], {}
    for m in METHODS:
        dest = f"mssql1.db.dbo.{m}"
        q(f"CREATE TABLE {S}.snap_{m} (k STRING, v STRING)")
        q(f"INSERT INTO {S}.snap_{m} VALUES " + ", ".join(f"('{r['k']}', '{r['v']}')" for r in SNAP))
        for n, op, r in EVENTS:
            key, val = synth.debezium(ENGINE, dest, op, r, COLS, n)
            v = json.dumps(val).replace("\\", "\\\\").replace("'", "\\'")
            rows.append(f"('{dest}', '{op}', parse_json('{json.dumps(key)}'), parse_json('{v}'))")
        src = CdcLog("s1", log, m, dest, ["k"], {"k": "STRING", "v": "STRING"}, seq=kind, collations=coll)
        method = silver.method_of(silver.keyed(src), next(r for r, (x, _) in silver.FROM_ROUTE.items() if x == m))[0]
        tables[m] = silver.Table(src, method, snapshot_table=f"{S}.snap_{m}", position=Position(kind, str(P)),
                                 group="0" if method == "shared" else "")
    q(f"INSERT INTO {log} VALUES " + ", ".join(rows))
    silver_round.run(wh, tables, S, Position(kind, str(CUT)), threads=4, first=True)
    silver_round.run(wh, tables, S, Position(kind, "2000"), threads=4)
    out = {}
    for m, t in tables.items():   # the rows as bytes: UTF8_BINARY, so 'abc' and 'ABC' differ here
        got = {(r[0], r[1]) for r in q(f"SELECT collate(k, 'UTF8_BINARY'), v FROM {S}.`{m}`")}
        out[m] = (t.method, sorted(got), got == WANT)
    return out


if __name__ == "__main__":
    w = WorkspaceClient(profile=os.environ["PROFILE"])
    wh = Warehouse(os.environ["WAREHOUSE"], w)
    sch = os.environ.get("SCHEMA", "lfc_log_silver_collation")
    bad = 0
    for collated in (False, True):
        for m, (method, got, ok) in run(wh, os.environ["CATALOG"], sch, collated).items():
            print(f"{'collated' if collated else 'plain   '} {m:6} ({method:6}): {'ok  ' if ok else 'DIFF'} {got}", flush=True)
            bad += collated and not ok
    print(f"want {sorted(WANT)}")
    sys.exit(1 if bad else 0)
