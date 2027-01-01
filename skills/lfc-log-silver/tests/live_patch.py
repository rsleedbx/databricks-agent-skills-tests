"""live_patch.py: a patch on a warehouse from a real source (a SQL Server table through a UC connection): a MERGE
silver table built from its snapshot, KEYS of its rows made wrong in silver (a value changed, some deleted, as many
phantom keys added), then only those keys read again (lfc_change_source.patch, in parts under the source's cap) and
applied (silver.patch). Silver must equal the source again, every other row untouched. Not an offline test.

    PROFILE=<p> WAREHOUSE=<id> CATALOG=<c> CONNECTION=<uc conn> DATABASE=<db> TABLE=<schema.table> \
        [KEYS=2500] [SCHEMA=<scratch>] python3 -I live_patch.py
"""
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-log-silver", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from databricks.sdk import WorkspaceClient  # noqa: E402
from lfc_change_source import formats, intake, patch  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_log_silver import silver, silver_round  # noqa: E402

TYPES = {"int": "INT", "bigint": "BIGINT", "smallint": "SMALLINT", "tinyint": "SMALLINT", "bit": "BOOLEAN",
         "float": "DOUBLE", "real": "FLOAT", "date": "DATE", "datetime": "TIMESTAMP_NTZ", "datetime2": "TIMESTAMP_NTZ"}


def source_columns(wh, conn: str, db: str, schema: str, table: str) -> tuple:
    """([{name, type}], [key columns]) from the source's INFORMATION_SCHEMA."""
    q = ("SELECT c.ORDINAL_POSITION, c.COLUMN_NAME, c.DATA_TYPE, c.NUMERIC_PRECISION, c.NUMERIC_SCALE, "
         "k.ORDINAL_POSITION AS pk FROM INFORMATION_SCHEMA.COLUMNS c LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k "
         "ON k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.TABLE_NAME = c.TABLE_NAME AND k.COLUMN_NAME = c.COLUMN_NAME "
         f"WHERE c.TABLE_SCHEMA = '{schema}' AND c.TABLE_NAME = '{table}'")
    rows = wh.sql(f"SELECT * FROM remote_query({intake._lit(conn)}, database => {intake._lit(db)}, "
                  f"query => {intake._lit(q)}) ORDER BY 1").collect()
    cols = [{"name": r[1], "type": f"DECIMAL({r[3]},{r[4]})" if r[2] in ("decimal", "numeric") else
             TYPES.get(r[2], "STRING")} for r in rows]
    keys = [r[1] for r in sorted((r for r in rows if r[5] is not None), key=lambda r: int(r[5]))]
    return cols, keys


def main() -> int:
    w = WorkspaceClient(profile=os.environ["PROFILE"])
    wh = Warehouse(os.environ["WAREHOUSE"], w)
    q = lambda s: wh.sql(s).collect()  # noqa: E731
    conn, db = os.environ["CONNECTION"], os.environ["DATABASE"]
    sch_src, tbl = os.environ["TABLE"].split(".")
    n = int(os.environ.get("KEYS", "2500"))
    S = f"`{os.environ['CATALOG']}`.`{os.environ.get('SCHEMA', 'lfc_log_silver_patch')}`"
    q(f"DROP SCHEMA IF EXISTS {S} CASCADE")
    q(f"CREATE SCHEMA {S}")
    cols, keys = source_columns(wh, conn, db, sch_src, tbl)
    if len(keys) != 1:
        raise SystemExit(f"{sch_src}.{tbl}: one key column wanted here, not {keys}")
    k = keys[0]
    other = next(c["name"] for c in cols if c["name"] != k and c["type"] == "STRING")
    src_name = f"[{sch_src}].[{tbl}]"
    t0 = time.time()
    snap = intake.remote_query(wh, conn, db, src_name, f"{S}.snap", cols)   # the snapshot, and the truth after
    print(f"snapshot: {snap['rows']} rows, {snap['bytes']} bytes, {time.time() - t0:.1f}s", flush=True)
    kind = formats.DEBEZIUM["SQLSERVER"]["position"]
    q(f"CREATE TABLE {S}.cdc_log (destination STRING, operation STRING, key VARIANT, value VARIANT)")   # no changes
    src = CdcLog("s1", f"{S}.cdc_log", tbl, f"mssql1.{db}.{sch_src}.{tbl}", keys,
                 {c["name"]: c["type"] for c in cols}, seq=kind)
    t = silver.Table(src, "merge", snapshot_table=f"{S}.snap", position=Position(kind, "1000"))
    silver_round.run(wh, {tbl: t}, S, Position(kind, "2000"), threads=1, first=True)
    target = f"{S}.`{tbl}`"
    # wrong in silver: n keys spread over the table, a value changed in most, every 5th deleted, n // 5 phantoms
    q(f"CREATE TABLE {S}.wrong AS SELECT `{k}` FROM {S}.snap ORDER BY hash(`{k}`) LIMIT {n}")
    q(f"UPDATE {target} SET `{other}` = 'wrong' WHERE `{k}` IN (SELECT `{k}` FROM {S}.wrong)")
    q(f"DELETE FROM {target} WHERE `{k}` IN (SELECT `{k}` FROM {S}.wrong WHERE pmod(hash(`{k}`), 5) = 0)")
    q(f"INSERT INTO {target} (`{k}`, `{other}`) SELECT `{k}` + 1000000000, 'phantom' FROM {S}.wrong "
      f"WHERE pmod(hash(`{k}`), 5) = 1")
    q(f"CREATE TABLE {S}.suspect AS SELECT `{k}` FROM {S}.wrong UNION ALL SELECT `{k}` + 1000000000 FROM {S}.wrong "
      f"WHERE pmod(hash(`{k}`), 5) = 1")
    diff = f"SELECT count(*) FROM ((SELECT * FROM {target}) EXCEPT ALL (SELECT * FROM {S}.snap))"
    before = int(q(diff)[0][0])
    t0 = time.time()
    ks = patch.keys_from(wh, f"{S}.suspect", keys)
    got = patch.fetch(wh, "sqlserver", conn, db, src_name, keys, ks, f"{S}.patch", cols,
                      bytes_per_row=patch.bytes_per_row(wh, f"{S}.snap"))
    fetched = time.time() - t0
    applied = silver.patch(wh, t, S, tbl, f"{S}.patch", f"{S}.suspect", Position(kind, "1500"))
    extra = int(q(diff)[0][0])
    missing = int(q(f"SELECT count(*) FROM ((SELECT * FROM {S}.snap) EXCEPT ALL (SELECT * FROM {target}))")[0][0])
    print(f"wrong rows before: {before}; keys {got['keys']}, parts {got['parts']}, patch rows {got['rows']}, "
          f"fetch {fetched:.1f}s, apply {applied['seconds']}s; after: {extra} extra, {missing} missing", flush=True)
    q(f"DROP SCHEMA {S} CASCADE")
    return 1 if extra or missing or not before else 0


if __name__ == "__main__":
    sys.exit(main())
