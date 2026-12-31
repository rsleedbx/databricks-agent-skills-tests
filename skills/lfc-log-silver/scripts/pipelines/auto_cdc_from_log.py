# A Lakeflow pipeline source: a streaming table per source table, kept by an AUTO CDC flow (SCD type 1) from the shared
# change log (lfc_change_source), all tables in one pipeline update. Configuration:
#   cdc.logs     the change log tables, comma separated (a table moved between logs: each log's events are read;
#                positions order them): an entry without "logs" of its own reads these
#   cdc.tables   a JSON file (workspace path): [{"destination", "target", "keys": [...], "exprs": [...], "seq": ...,
#                "logs": [...]}]: each column's SQL from an event, the position's SQL and the logs its events are in
#                (lfc_log_silver.silver.auto_cdc_tables writes it from any lfc_change_source source)
#                An entry with "history": <name> also gets that table, every version (SCD type 2, __START_AT and
#                __END_AT), from the same events less a producer's replays: with "replays_s" > 0 (a restart re-sends
#                the events after its offset under new positions within that many seconds), an event with the same
#                destination, idempotency key, key, operation and row as one within that window is dropped. That window
#                is a watermark on value:ts_ns: an event arriving more than replays_s behind the newest one read
#                before it, in an earlier update, is dropped too. A producer's own events come in ts_ns order (its
#                send time), so only a replay comes so late; replays_s is 0 (no watermark) where a replay keeps its
#                position (an LSN, a binlog position)
#                An entry with "snapshot": {"table", "columns", "position"} also gets a flow streaming that snapshot,
#                a Delta table with the source's column names and types (the snapshot contract: lfc_log_silver.silver
#                Table.snapshot_table), its rows sorted at the snapshot's position, before every change after it;
#                skipChangeCommits, so a later snapshot run's rewrite doesn't stop the stream
#                A table group's entry (n:1, keys _source then the table's) has "destinations", every member's, for
#                "destination", and its snapshot a "where" (its members' rows of a shared table) and a
#                "position_sql" (each row's member's position, by _source) for "position"
#                A snapshot with "staging": [{"path": <root>/snapshot/<table id>/, "source": <member>, "columns":
#                [[<column id>, <name>], ...]}] reads each member's snapshot files where the gateway wrote them (Auto
#                Loader, parquet), not a Delta copy; its "position_sql" may name __sequence (each row's cursor)
#                A "logs" entry {"gateway_root": <staging root>, "gateway": <name>, "keys": <land.gateway_keys>}
#                (keys optional: without them each row's key is NULL, as an unkeyed landing) reads that gateway's change files
#                where it wrote them (Auto Loader, lfc_change_source.autoloader.gateway_stream: the log's columns), not
#                a landed log: no landing hop between the gateway and this pipeline
#   cdc.package  the folder holding lfc_change_source, a workspace path
import json
import sys

from pyspark import pipelines as dp

conf = spark.conf  # noqa: F821  spark: the pipeline's session
sys.path.insert(0, conf.get("cdc.package"))
from lfc_change_source.contract import DELETE, OP, SEQ, UPSERT  # noqa: E402

LOGS = [x.strip() for x in conf.get("cdc.logs").split(",") if x.strip()]
PART = conf.get("cdc.log_partition", "")   # the logs' partition column by table's name, if they have one
with open(conf.get("cdc.tables")) as f:
    TABLES = json.load(f)


def _read(x: dict):
    """One "logs" entry as a stream of the log's columns: a landed log table, or a gateway's staging (module doc)."""
    if x.get("gateway_root"):
        from lfc_change_source import autoloader
        return autoloader.gateway_stream(spark, x["gateway_root"], x.get("gateway", ""),  # noqa: F821
                                         keys=x.get("keys"))   # land.gateway_keys: each row's key, as landing fills it
    return spark.readStream.option("skipChangeCommits", "true").table(x["fq"])  # noqa: F821


def changes(t: dict, unreplayed: bool = False):
    """One table's events from each of its logs, its columns typed, with _op and _seq (the gateway's cursor, then a
    delete before an insert at one cursor); snapshot rows (operation read) are upserts that sort first (cursor '' or
    the snapshot's own). unreplayed: a producer's replays dropped (the history's: module doc)."""
    from functools import reduce
    cols = t["exprs"]
    op = f"CASE operation WHEN 'delete' THEN '{DELETE}' ELSE '{UPSERT}' END AS {OP}"
    seq = f"named_struct('v', {t['seq']}, 'o', CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS {SEQ}"
    dests = ["'" + d.replace("'", "") + "'" for d in t.get("destinations") or [t["destination"]]]   # a group's: every member's
    dest = f"destination = {dests[0]}" if len(dests) == 1 else f"destination IN ({', '.join(dests)})"
    names = {d.strip("'").rsplit(".", 1)[-1] for d in dests}
    part = ""
    if PART and len(names) == 1:   # a log partitioned by table: the stream reads only its table's files
        part = f"{PART} = '{names.pop()}' AND "
    # skipChangeCommits: a rewrite of rows already read (land.backfill_keys' UPDATE) or a checkpoint's trim is
    # skipped, not a failed stream
    logs = [x if isinstance(x, dict) else {"fq": x} for x in t.get("logs") or LOGS]   # {fq, where}: a part of one
    w = int(t.get("replays_s") or 0)
    if w and any(x.get("gateway_root") for x in logs):   # a gateway resends under its own cursor: nothing to drop
        raise ValueError(f"{t['target']}: replays_s {w} with a gateway_root log; a gateway's replays keep their "
                         "position, so its entries take replays_s 0")
    parts = [_read(x).where(("" if x.get("gateway_root") else part)   # staging has no partition column
                            + f"{dest} AND operation <> 'resolved'" + (f" AND {x['where']}" if x.get("where") else ""))
             for x in logs]
    events = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)   # a log with more columns
    if unreplayed and w:   # a replay has its original's idempotency key and row; its position is new
        events = (events.selectExpr("*", "timestamp_micros(value:ts_ns::BIGINT DIV 1000) AS _t",
                                    "TO_JSON(key) AS _key", "TO_JSON(value:after) AS _after")
                  .withWatermark("_t", f"{w} seconds")   # the row's key too: a delete's after is NULL
                  .dropDuplicatesWithinWatermark(["destination", "idempotency_key", "_key", "operation", "_after"]))
    return events.selectExpr(*cols, op, seq)


def snapshot(t: dict):
    """The table's snapshot, a Delta table streamed: its columns by name, an upsert each, at its position."""
    s = t["snapshot"]
    pos = str(s.get("position", "")).replace("'", "")
    # the same sequencing type as the change flow's (AUTO CDC refuses two types into one target): the position's SQL
    # type, nullable like an event field
    v = f"CAST(nullif('{pos}', '') AS {t.get('seq_type', 'STRING')})"   # no position: NULL, before every change
    if s.get("position_sql"):   # a table group's: each row at its member's position (looked up by _source)
        v = f"CAST({s['position_sql']} AS {t.get('seq_type', 'STRING')})"
    # a column the snapshot table lacks (added since) comes as its default (the entry's exprs, silver.snapshot_exprs)
    cols = s.get("exprs") or ["`" + c.replace("`", "``") + "`" for c in s["columns"]]
    if s.get("staging"):   # the gateway's snapshot files where it wrote them (module doc)
        return staged_snapshot(s).selectExpr(*cols, f"'{UPSERT}' AS {OP}", f"named_struct('v', {v}, 'o', 0) AS {SEQ}")
    rows = spark.readStream.option("skipChangeCommits", "true").table(s["table"])  # noqa: F821
    if s.get("where"):   # a shared table's: these members' rows
        rows = rows.where(s["where"])
    return (rows.selectExpr(*cols, f"'{UPSERT}' AS {OP}", f"named_struct('v', {v}, 'o', 0) AS {SEQ}"))


def staged_snapshot(s: dict):
    """A snapshot entry's "staging" parts as one stream: each part's parquet files (Auto Loader), its columns by id
    renamed, its member as _source, and __sequence (the cursor the snapshot was taken at, empty for change tracking)."""
    from functools import reduce

    def part(x: dict):
        df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "parquet")  # noqa: F821
              .option("pathGlobFilter", "*.parquet").load(x["path"]))
        have = None if df.columns is None else set(df.columns)   # the files' columns (None: not known)
        # a column added after this snapshot was taken: not in its files, NULL (the entry's exprs type it)
        cols = [f"`{cid}` AS `{name.replace('`', '``')}`" if cid and (have is None or cid in have)
                else f"NULL AS `{name.replace('`', '``')}`" for cid, name in x["columns"]]   # cid None: not its column
        src = x["source"].replace("'", "")
        return df.selectExpr(*cols, f"'{src}' AS `_source`", "CAST(__sequence AS STRING) AS __sequence")
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), [part(x) for x in s["staging"]])


def define(t: dict) -> None:
    view, snap = f"_v_{t['target']}", f"_s_{t['target']}"
    dp.view(name=view)(lambda: changes(t))
    if t.get("snapshot"):
        dp.view(name=snap)(lambda: snapshot(t))
    targets = [(t["target"], 1, view)]
    if t.get("history"):   # every version, from the events less the replays
        hview = f"_h_{t['target']}"
        dp.view(name=hview)(lambda: changes(t, unreplayed=True))
        targets.append((t["history"], 2, hview))
    for target, scd, src in targets:
        # timestampNtz on: a source's timestamp without a time zone (SQL Server's DATETIME2) is TIMESTAMP_NTZ, and
        # a streaming table refuses that type until the feature is enabled (DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT)
        dp.create_streaming_table(name=target, table_properties={"delta.feature.timestampNtz": "supported"})
        common = {"target": target, "keys": t["keys"], "sequence_by": SEQ, "apply_as_deletes": f"{OP} = '{DELETE}'",
                  "except_column_list": [OP, SEQ], "stored_as_scd_type": scd}
        dp.create_auto_cdc_flow(source=src, name=f"{target}_changes", **common)
        if t.get("snapshot"):
            dp.create_auto_cdc_flow(source=snap, name=f"{target}_snapshot", **common)


for table in TABLES:
    define(table)
