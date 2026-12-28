"""fanin: a fan-in ingestion created the way an integrated CDC pipeline is (name, catalog, schema, an
ingestion_definition with a connector_type and objects), with these connector types:

  fanin_dbz_zbus   Debezium Server through Zerobus, deployed by you: change_log names the append-only log it writes,
                   snapshot_volume the Volume with _sources.yaml (each source's snapshot table and position) and
                   _schema/ (what zerobus-debezium-test writes there), source_type the database. create() makes a
                   view cdc_log over your log in catalog.schema; land() runs one FlowThrough round (lfc-log-silver
                   flowthrough: routing, then each table's silver), no pipeline; with dashboard_warehouse (a SQL
                   warehouse id), the first land() deploys the FlowThrough dashboard on each silver schema; with
                   observe_rounds (n), the first n land()s observe (flowthrough.step's observe_rounds) and the next
                   pins the plan; history (default true: every version kept, <table>__history; false: latest rows
                   only) and silver_method (view, merge_round or merge_changed: every table's silver cell; default:
                   routing's by each table's class)
  fanin_crdb_cdf   CockroachDB changefeed files (format='json') in a Volume: changefeed_path holds a folder a table
                   (changefeed_folder, default the table's name); table objects with primary_keys, in key order;
                   land() copies the new files into <catalog>.<schema>.cdc_log (lfc-change-source land.changefeed)

catalog and schema hold this ingestion's own tables: the change log (or the view over yours), its state `_fanin`,
and its silver. Each call is safe to repeat. Other connector types can be added to CONNECTORS: create(w, spark, p,
d) fills p["parts"], land(w, spark, p) returns what it landed.

    from lfc_fanin import fanin
    p = fanin.create(w, spark, name="orders-fanin", catalog="main", schema="orders_fanin",
                     ingestion_definition={"connector_type": "fanin_dbz_zbus", "source_type": "SQLSERVER",
                                           "change_log": "main.dbz.cdc_log", "snapshot_volume": "/Volumes/main/dbz/snapshot"})
    fanin.land(w, spark, p)      # each run: silver catches up from the log
"""
from __future__ import annotations

import json
import re

# each source_type's position in its Debezium events (lfc-change-source cdc_log SEQUENCES); MySQL: binary values as
# hex text. YugabyteDB: its Debezium Server's log (zerobus_debezium.vm --sink zerobus), by ts_ns as the skill's
DBZ_SEQ = {"SQLSERVER": "change_lsn", "POSTGRESQL": "lsn", "MYSQL": "binlog", "ORACLE": "scn_rs", "DB2": "db2_lsn",
           "INFORMIX": "ifx_lsn", "COCKROACHDB": "ts_ns", "YUGABYTEDB": "ts_ns"}
# the snapshot registry's engine for each (lfc_change_source.snapshot): routing refuses a method it can't take
DBZ_ENGINE = {t: "postgres" if t == "POSTGRESQL" else t.lower() for t in DBZ_SEQ}
DBZ_BINHEX = {"MYSQL"}
DBZ_FK_ACTIONS = {"MYSQL"}   # a log without its foreign keys' ON DELETE actions: silver derives them (lfc-log-silver fk)


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def fq(catalog: str, schema: str, table: str) -> str:
    return f"{_q(catalog)}.{_q(schema)}.{_q(table)}"


def quoted(name: str) -> str:
    """catalog.schema.table quoted part by part (a name already in backticks is kept)."""
    return name if "`" in name else ".".join(_q(x) for x in name.split("."))


def ensure_state(spark, catalog: str, schema: str) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {_q(catalog)}.{_q(schema)}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {fq(catalog, schema, '_fanin')} (name STRING, connector_type STRING, "
              "spec STRING, parts STRING, updated_at TIMESTAMP) COMMENT 'lfc_fanin: each ingestion and what it created'")


def load(spark, catalog: str, schema: str, name: str) -> dict:
    """The parts an earlier run of this fan-in recorded ({} the first time)."""
    rows = spark.sql(f"SELECT parts FROM {fq(catalog, schema, '_fanin')} WHERE name = :n", args={"n": name}).collect()
    return json.loads(rows[0][0]) if rows and rows[0][0] else {}   # a Row or a tuple (a warehouse session)


def save(spark, p: dict) -> None:
    spark.sql(f"MERGE INTO {fq(p['catalog'], p['schema'], '_fanin')} s USING (SELECT :n AS name, :c AS ct, :s AS spec, "
              ":p AS parts) n ON s.name = n.name WHEN MATCHED THEN UPDATE SET s.connector_type = n.ct, s.spec = n.spec, "
              "s.parts = n.parts, s.updated_at = current_timestamp() WHEN NOT MATCHED THEN INSERT (name, connector_type, "
              "spec, parts, updated_at) VALUES (n.name, n.ct, n.spec, n.parts, current_timestamp())",
              args={"n": p["name"], "c": p["connector_type"], "s": json.dumps(p["ingestion_definition"]),
                    "p": json.dumps(p["parts"])})


def not_yet(e: Exception) -> bool:
    """A Volume folder not written yet (not a missing table, schema or pipeline)."""
    t = str(e)
    return ("PATH_NOT_FOUND" in t or "CF_PATH_DOES_NOT_EXIST" in t   # read_files on a folder not written yet
            or (type(e).__name__ in ("NotFound", "ResourceDoesNotExist") and "/Volumes/" in t))


def _read_yaml(w, path: str):
    import yaml
    return yaml.safe_load(w.files.download(path).contents.read())


def dbz_schema(w, volume: str) -> dict:
    """{table: canonical columns}: <volume>/_schema/schema.yaml, then each _schema/tables/<table>.yaml over it (a
    table's evolved schema)."""
    out = {t["name"]: t["columns"] for t in _read_yaml(w, f"{volume}/_schema/schema.yaml")["tables"]}
    try:
        for e in w.files.list_directory_contents(f"{volume}/_schema/tables"):
            if e.name.endswith(".yaml"):
                out.update({t["name"]: t["columns"] for t in _read_yaml(w, f"{volume}/_schema/tables/{e.name}")["tables"]})
    except Exception as e:  # noqa: BLE001  no evolved tables (the SDK's NotFound names no path)
        if not (not_yet(e) or type(e).__name__ in ("NotFound", "ResourceDoesNotExist")):
            raise
    return out


def foreign_keys(w, volume: str) -> list:
    """The tables with their foreign keys (fk_constraints): <volume>/_schema/foreign_keys.yaml, the model's that
    zerobus_debezium.vm writes (the schema it reads through a connection has none), else _schema/schema.yaml's."""
    try:
        return _read_yaml(w, f"{volume}/_schema/foreign_keys.yaml")["tables"]
    except Exception as e:  # noqa: BLE001  not written: the schema's own
        if not (not_yet(e) or type(e).__name__ in ("NotFound", "ResourceDoesNotExist")):
            raise
    return _read_yaml(w, f"{volume}/_schema/schema.yaml")["tables"]


def snapshotted(w, volume: str) -> set | None:
    """{(table, source prefix)} with a snapshot table: <volume>/_snapshot.tsv (intake's record: the tables with rows
    at T), or None without one (every table then has its snapshot table)."""
    try:
        text = w.files.download(f"{volume}/_snapshot.tsv").contents.read().decode()
    except Exception as e:  # noqa: BLE001  not written
        if not_yet(e) or type(e).__name__ in ("NotFound", "ResourceDoesNotExist"):
            return None
        raise
    return {tuple(r.split("\t")[:2]) for r in text.splitlines() if r.count("\t") >= 1}


def dbz_sources(w, p: dict) -> list:
    """Each source in _sources.yaml: {label (its destination prefix, its rows' _source), tag (a name for its schema),
    sources: {table: a change source over the customer's log}, extra: {table: its snapshot table and position},
    edges: {child: its foreign keys with an ON DELETE action}}. Columns typed by the canonical schema (lfc_medallion's
    types, Debezium's encodings), a value that doesn't fit NULL and recorded (drift), a missing one its default;
    ordered by the source type's position; foreign key actions where the log lacks them (DBZ_FK_ACTIONS). The log as
    the source's entry says the skill reads it: replays_ns (a producer's restart re-sends events under new positions
    within this many: left out of the history) and before (its events carry the row before); 0 and false if not
    given. snapshot_method: how its snapshot was taken (the snapshot registry's name, which routing's Policy takes),
    '' if not given (the engine's default)."""
    import re

    from lfc_change_source.cdc_log import CdcLog, position_of
    from lfc_change_source.contract import Position
    from lfc_change_source.debezium import TEMPORAL
    from lfc_log_silver import fk
    from lfc_medallion.coltypes import ctype, spark_type
    part, st = p["parts"], p["parts"]["source_type"]
    schema, seq = dbz_schema(w, part["volume"]), DBZ_SEQ[st]
    fks = foreign_keys(w, part["volume"]) if st in DBZ_FK_ACTIONS else []
    have = snapshotted(w, part["volume"])
    out = []
    for s in _read_yaml(w, f"{part['volume']}/_sources.yaml")["sources"]:
        if s.get("snapshot_shared"):
            raise ValueError(f"{s['prefix']}: a shared snapshot (every source's rows in one table, by _source): "
                             "lfc-fanin reads a snapshot table a source")
        sources, extra = {}, {}
        for t, cols in schema.items():
            tem = {c["name"]: ctype(c) for c in cols if ctype(c) in TEMPORAL}
            sources[t] = CdcLog(s["prefix"], p["log"], t, f"{s['prefix']}.{t}",
                                [c["name"] for c in cols if c.get("primary_key")],
                                {c["name"]: spark_type(c) for c in cols}, seq=seq,
                                precision={c["name"]: c.get("precision") for c in cols if c["name"] in tem},
                                binhex=st in DBZ_BINHEX, kinds=tem, cast="TRY_CAST",
                                defaults={c["name"]: c["default"] for c in cols if c.get("default")},
                                replays_ns=int(s.get("replays_ns") or 0), before=bool(s.get("before")))
            if s.get("snapshot_table"):   # a table with no snapshot (no rows at T): built from the log alone
                made = have is None or (t, s["prefix"]) in have
                extra[t] = {"snapshot_table": f"{quoted(s['snapshot_table'])}.{_q(t)}" if made else None,
                            "position": Position(seq, position_of(seq, s.get("t_ns", 0)))}
        out.append({"label": s["prefix"], "tag": re.sub(r"[^a-z0-9_]", "_", s["prefix"].lower()), "sources": sources,
                    "extra": extra, "edges": fk.edges(fks, sources), "snapshot_method": s.get("snapshot_method") or ""})
    return out


def _dbz_create(w, spark, p: dict, d: dict) -> None:
    log, vol = d.get("change_log") or "", (d.get("snapshot_volume") or "").rstrip("/")
    if not log or not vol.startswith("/Volumes/"):
        raise ValueError("fanin_dbz_zbus: change_log (the append-only log Debezium writes, catalog.schema.table) and "
                         "snapshot_volume (/Volumes/..., _sources.yaml with each source's snapshot table, and _schema/)")
    st = (d.get("source_type") or "").upper()
    if st not in DBZ_SEQ:
        raise ValueError(f"fanin_dbz_zbus: source_type, one of {', '.join(DBZ_SEQ)}")
    log = quoted(log)
    rows = spark.sql(f"SELECT destination, count(*) AS n FROM {log} GROUP BY 1 ORDER BY 1").collect()
    p["log"] = log
    # the log under a plain name in the fan-in's schema: what its dashboard reads (lfc-log-silver dashboard)
    spark.sql(f"CREATE OR REPLACE VIEW {fq(p['catalog'], p['schema'], 'cdc_log')} COMMENT 'the change log Debezium "
              f"writes (fanin_dbz_zbus)' AS SELECT * FROM {log}")
    p["parts"] = {"destinations": {r[0]: int(r[1]) for r in rows}, "volume": vol, "source_type": st}   # a Row or a tuple (a warehouse session)


def not_by_group(srcs: list, observe_rounds: int) -> str:
    """Why several sources' silver can't be by table group (zerobus_debezium's rule, vm.settle_silver_by), or '':
    observe rounds (a group's one table isn't observed yet), MySQL's derived foreign key actions (a group's changes
    are the log's own), or a table that makes no group (lfc-change-source GroupLog.of: keyed, its members alike)."""
    from lfc_change_source.group_log import GroupLog
    if len(srcs) < 2:
        return "one source"
    if observe_rounds:
        return "observe_rounds"
    if any(s["edges"] for s in srcs):
        return "MySQL's foreign key actions, derived by silver"
    try:
        for t in dict.fromkeys(t for s in srcs for t in s["sources"]):
            GroupLog.of({s["label"]: s["sources"][t] for s in srcs if t in s["sources"]})
    except ValueError as x:
        return str(x)[:200]
    return ""


def by_group(srcs: list, observe_rounds: int) -> bool:
    """Several sources' silver by table group: not_by_group finds no reason against it."""
    return not not_by_group(srcs, observe_rounds)


def silver_by(spark, p: dict, srcs: list) -> bool:
    """Whether this fan-in's silver is by table group: as it was first landed (_fanin's silver_by; a fan-in whose
    <schema>_<source> schemas exist landed by source, its n:1 views hold the tables' names), else by_group's answer,
    kept in _fanin."""
    rec, why = p["parts"].get("silver_by"), not_by_group(srcs, int(p["ingestion_definition"].get("observe_rounds") or 0))
    if rec == "group" and why:   # its silver tables are the groups': by source would collide with them
        raise ValueError(f"fanin_dbz_zbus: this fan-in's silver is by table group (_fanin's silver_by), and {why}: "
                         "a new fan-in schema lands it by source")
    if rec:
        return rec == "group"
    if len(srcs) < 2:   # one source: its silver in the schema itself, the layout decided once there are several
        return False
    from lfc_log_silver.flowthrough import STATE
    if spark.sql(f"SHOW TABLES IN {_q(p['catalog'])}.{_q(p['schema'])} LIKE '{STATE}'").collect():
        raise ValueError("fanin_dbz_zbus: this fan-in landed one source's silver in its schema; its tables hold the "
                         "names several sources' silver needs: a new fan-in schema lands them")
    old = any(spark.sql(f"SHOW SCHEMAS IN {_q(p['catalog'])} LIKE '{p['schema']}_{s['tag']}'").collect() for s in srcs)
    p["parts"]["silver_by"] = "source" if old or why else "group"
    save(spark, p)
    return p["parts"]["silver_by"] == "group"


SILVER_METHODS = ("view", "merge_round", "merge_changed")   # silver_method: a job round's cells (no AUTO CDC pipeline)


def _dbz_policy(p: dict, tables, **kw):
    """The routing Policy of a fanin_dbz_zbus round: its ingestion_definition's history and silver_method."""
    from lfc_routing import routing
    d, m = p["ingestion_definition"], p["ingestion_definition"].get("silver_method")
    return routing.Policy(shared_log=p["log"], history="all" if d.get("history", True) else (),
                          engine=DBZ_ENGINE[p["parts"]["source_type"]],
                          silver_chosen={t: m for t in tables} if m else {}, **kw)


def _dbz_group(spark, p: dict, srcs: list, to) -> dict:
    """One FlowThrough step for every source (by_group): each table a table group (lfc-change-source GroupLog), every
    source a member under its prefix (_source), its one silver table and history in the fan-in's schema."""
    from lfc_change_source.group_log import GroupLog
    from lfc_log_silver import flowthrough
    tables = list(dict.fromkeys(t for s in srcs for t in s["sources"]))
    groups = {t: GroupLog.of({s["label"]: s["sources"][t] for s in srcs if t in s["sources"]}) for t in tables}
    extra = {t: {k: {s["label"]: s["extra"][t][k] for s in srcs if t in s["extra"]}
                 for k in ("snapshot_table", "position")} for t in tables if any(t in s["extra"] for s in srcs)}
    policy = _dbz_policy(p, tables, snapshot_method=srcs[0]["snapshot_method"])
    got = flowthrough.step(spark, f"{_q(p['catalog'])}.{_q(p['schema'])}", groups,
                           {s["label"]: to for s in srcs}, policy, extra=extra)
    if got["auto_cdc"]:   # its flows need a continuous pipeline, which this job doesn't run yet
        raise RuntimeError(f"fanin_dbz_zbus: AUTO CDC routes need their pipeline: {sum(map(len, got['auto_cdc']))} tables")
    return {"_groups": {k: got[k] for k in ("routes", "moves", "held", "silver") if k in got}}


def _dbz_land(w, spark, p: dict) -> dict:
    """One FlowThrough round (lfc-log-silver flowthrough.step): each table routed by its size and measured rate
    (lfc-routing), its silver and its history (every keyed table) built or brought up to the log's newest position.
    One source: in the fan-in's schema. Several, by_group: one table and one history a table group in the fan-in's
    schema, keyed by _source. Else each source in <schema>_<source>, then one n:1 view a table in the fan-in's
    schema, with _source (lfc-medallion stack_sql)."""
    from lfc_change_source.cdc_log import SEQUENCES, TEXT, position_of
    from lfc_change_source.contract import Position
    from lfc_log_silver import fk, flowthrough, history
    from lfc_medallion.stack import stack_sql
    seq = DBZ_SEQ[p["parts"]["source_type"]]
    newest = spark.sql(f"SELECT max({SEQUENCES[seq]}) FROM {p['log']} WHERE operation <> 'resolved'").collect()[0][0]
    to = Position(seq, str(newest) if newest is not None else position_of(seq, 0))
    srcs = dbz_sources(w, p)
    many, out = len(srcs) > 1, {}
    waiting, observed = set(), set()   # observe_rounds: keyless tables with no silver yet; tables a source observed
    group = silver_by(spark, p, srcs)
    if group:
        out = _dbz_group(spark, p, srcs, to)
    for src in [] if group else srcs:
        sch = f"{p['schema']}_{src['tag']}" if many else p["schema"]
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {_q(p['catalog'])}.{_q(sch)}")
        snaps = {t: (f"SELECT * FROM {e['snapshot_table']}", e["position"]) for t, e in src["extra"].items()
                 if e["snapshot_table"]}
        sources = fk.with_actions(src["sources"], src["edges"], snaps)
        policy = _dbz_policy(p, src["sources"], snapshot_method=src["snapshot_method"],
                             own_table={t: "foreign key actions" for t in src["edges"]})
        got = flowthrough.step(spark, f"{_q(p['catalog'])}.{_q(sch)}", sources, to, policy, extra=src["extra"],
                               observe_rounds=int(p["ingestion_definition"].get("observe_rounds") or 0))
        if got["auto_cdc"]:   # its flows need a continuous pipeline, which this job doesn't run yet
            raise RuntimeError(f"fanin_dbz_zbus: AUTO CDC routes need their pipeline: {sum(map(len, got['auto_cdc']))} tables")
        out[src["label"]] = {k: got[k] for k in ("routes", "moves", "held", "silver", "left_out", "observing")
                             if k in got}
        waiting |= set(got.get("left_out", ()))
        observed |= set(sources) if "observing" in got else set()
    wh = p["ingestion_definition"].get("dashboard_warehouse")
    every = [p["schema"]] if group or not many else [f"{p['schema']}_{s['tag']}" for s in srcs]
    # create()'s: every one deployed, kept in _fanin (one of a schema no longer this fan-in's too: its dashboard stays)
    had = p["parts"].get("dashboards") or {}
    if wh and set(every) - set(had):   # silver's schemas and state are there now; each kept in _fanin once deployed
        from lfc_log_silver import dashboard
        p["parts"]["dashboards"] = dashboard.each(w, wh, p["catalog"], every, p["log"], have=had)
        if p["parts"]["dashboards"] != had:
            out["_dashboards"] = p["parts"]["dashboards"]   # beside the sources' labels
            try:   # silver is built: a failed write is said, and the next run deploys these again
                save(spark, p)
            except Exception as x:  # noqa: BLE001
                import sys
                print(f"fanin: the dashboards weren't kept in _fanin: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)
    if many and not group:   # n:1: one table a name, every source's rows with its _source
        kind = "STRING" if seq in TEXT else "BIGINT"
        hist = p["ingestion_definition"].get("history", True)   # history: false builds no <t>__history to stack
        for t, s0 in srcs[0]["sources"].items():
            if t in waiting:   # observed, keyless: no silver to stack yet
                continue
            names = [t] + ([t + history.SUFFIX] if hist and s0.keys and t not in observed else [])   # every source's: pinned
            for n in names:
                extra_cols = [("__START_AT", kind), ("__END_AT", kind)] if n != t else []
                cols = {x["tag"]: list(x["sources"][t].columns.items()) + extra_cols for x in srcs if t in x["sources"]}
                sql = stack_sql(p["catalog"], f"{p['schema']}_", n, cols, labels={x["tag"]: x["label"] for x in srcs})
                spark.sql(f"CREATE OR REPLACE VIEW {fq(p['catalog'], p['schema'], n)} AS {sql}")
    return out


def _crdb_create(w, spark, p: dict, d: dict) -> None:
    from lfc_change_source import land
    path = d.get("changefeed_path") or ""
    if not path.startswith("/Volumes/"):
        raise ValueError("fanin_crdb_cdf: changefeed_path is the Volume folder holding a folder a table")
    objs = d.get("objects", [])
    if any("table" not in o for o in objs):
        raise ValueError("fanin_crdb_cdf: list tables (a changefeed writes a folder a table); no schema objects")
    tables = [o["table"] for o in objs]
    bad = [t["source_table"] for t in tables if not t.get("primary_keys")]
    if bad:
        raise ValueError(f"fanin_crdb_cdf: primary_keys (in key order) for {bad[:5]}: the key is read from the "
                         "event's key array")
    folders = [t.get("changefeed_folder") or t["source_table"] for t in tables]
    if len(set(folders)) != len(folders):
        raise ValueError("fanin_crdb_cdf: two tables share a changefeed folder: set changefeed_folder")
    land.ensure_log(spark, p["log"])
    p["parts"] = {"changefeed_path": path, "tables": tables}


def _crdb_land(w, spark, p: dict) -> dict:
    from lfc_change_source import land
    out = {}
    for t in p["parts"]["tables"]:
        dest = f"{t['source_catalog']}.{t['source_schema']}.{t['source_table']}"
        folder = t.get("changefeed_folder") or t["source_table"]
        try:
            out[dest] = land.changefeed(spark, f"{p['parts']['changefeed_path']}/{folder}", p["log"], dest,
                                        t["primary_keys"], p["name"])
        except Exception as e:  # noqa: BLE001  no files for this table yet
            if not not_yet(e):
                raise
            out[dest] = 0
    return out


# connector type -> (create(w, spark, p, d): fills p["parts"], land(w, spark, p): what it landed)
CONNECTORS = {"fanin_dbz_zbus": (_dbz_create, _dbz_land), "fanin_crdb_cdf": (_crdb_create, _crdb_land)}


def create(w, spark, name: str, catalog: str, schema: str, ingestion_definition: dict) -> dict:
    """A fan-in ingestion (module doc): what it created, also kept in <catalog>.<schema>._fanin."""
    d = dict(ingestion_definition)
    ct = d.get("connector_type")
    if ct not in CONNECTORS:
        raise ValueError(f"connector_type {ct!r}: one of {', '.join(CONNECTORS)}")
    if not re.fullmatch(r"[0-9]+", str(d.get("observe_rounds") or 0).strip()):   # as land()'s int() reads it
        raise ValueError(f"observe_rounds {d['observe_rounds']!r}: a whole number of runs (0: none observed)")
    if not isinstance(d.get("history", True), bool):
        raise TypeError(f"history {d['history']!r}: true (every version kept) or false (latest rows only)")
    if d.get("silver_method") not in (None, *SILVER_METHODS):
        raise ValueError(f"silver_method {d['silver_method']!r}: one of {', '.join(SILVER_METHODS)}")
    ensure_state(spark, catalog, schema)
    p = {"name": name, "catalog": catalog, "schema": schema, "connector_type": ct, "ingestion_definition": d,
         "log": fq(catalog, schema, d.get("change_log_table", "cdc_log")), "parts": {}}
    CONNECTORS[ct][0](w, spark, p, d)
    before = load(spark, catalog, schema, name)
    for k in ("dashboards", "silver_by"):   # an earlier run's: the dashboards land() deployed, silver's layout
        if before.get(k):
            p["parts"][k] = before[k]
    save(spark, p)
    return p


def land(w, spark, p: dict) -> dict:
    """One run: what this connector type lands (new changefeed files), or one silver update (fanin_dbz_zbus)."""
    return CONNECTORS[p["connector_type"]][1](w, spark, p)
