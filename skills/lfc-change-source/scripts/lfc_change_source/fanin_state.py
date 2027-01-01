"""fanin_state: the state and naming a fan-in ingestion shares with the connectors that land into it (lfc-fanin's
fanin_dbz_zbus and fanin_crdb_cdf, lfc-gateway-control's fanin_cdc): its _fanin record, the connector registry, and
quoting. A library module, so a connector needs neither lfc_fanin nor the other connectors to use it."""
from __future__ import annotations

import json

CONNECTORS: dict = {}   # connector_type: (create(w, spark, p, d), land(w, spark, p)); each connector registers its own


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


class NotStaged(Exception):
    """A staging read that found nothing to use yet (a snapshot with no rows whose token isn't FINISHED): not_yet."""


def not_yet(e: Exception) -> bool:
    """A Volume folder not written yet (not a missing table, schema or pipeline). The one test every read of a staging
    or fan-in folder uses: the folder is missing (PATH_NOT_FOUND, CF_PATH_DOES_NOT_EXIST_FOR_READ_FILES), it has no data
    file to infer a schema from (UNABLE_TO_INFER_SCHEMA), or it has no file to list `path` from (UNRESOLVED_COLUMN `path`).
    The SQL connector raises these as its server error, the codes in the message."""
    if isinstance(e, NotStaged):
        return True
    t = str(e)
    if any(code in t for code in NOT_YET_CODES):
        return True
    if "UNRESOLVED_COLUMN" in t and "`path`" in t:
        return True
    return type(e).__name__ in ("NotFound", "ResourceDoesNotExist") and "/Volumes/" in t


NOT_YET_CODES = ("PATH_NOT_FOUND", "CF_PATH_DOES_NOT_EXIST", "UNABLE_TO_INFER_SCHEMA")


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def fq(catalog: str, schema: str, table: str) -> str:
    return f"{_q(catalog)}.{_q(schema)}.{_q(table)}"


def quoted(name: str) -> str:
    """catalog.schema.table quoted part by part (a name already in backticks is kept)."""
    return name if "`" in name else ".".join(_q(x) for x in name.split("."))


def lit(v) -> str:
    """A value as a Spark SQL literal: NULL, true or false, a number as it prints, else text in single quotes with \\
    and ' escaped (Spark's default escapes)."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


GROUP_SOURCE = "_source"   # the column a table group's silver keeps each member's label in


def columns(spark, table: str) -> list:
    """A table's column names (DESCRIBE's rows up to its partition and detail sections)."""
    out = []
    for r in spark.sql(f"DESCRIBE TABLE {table}").collect():
        if not r[0] or str(r[0]).startswith("#"):
            break
        out.append(str(r[0]))
    return out


def check_group_layout(spark, schema: str, tables: list) -> None:
    """Refuses a silver schema whose tables were built before a table group kept its member's label (no _source): a
    round would add rows that conflict with them. Only those tables are named for a rebuild; the schema's state (the
    deploy record, _fanin) stays. A schema not made yet has nothing to check."""
    try:
        names = {str(r[1]) for r in spark.sql(f"SHOW TABLES IN {schema}").collect()}
    except Exception as e:  # noqa: BLE001  the schema isn't there yet: the round makes it
        if "SCHEMA_NOT_FOUND" in str(e) or "not found" in str(e).lower():
            return
        raise
    old = [t for t in tables if t in names and GROUP_SOURCE not in columns(spark, f"{schema}.{_q(t)}")]
    if old:
        drop = "; ".join(f"DROP TABLE IF EXISTS {schema}.{_q(t)}, {schema}.{_q(t + '__history')}" for t in old)
        raise ValueError(f"{schema}: {len(old)} silver table(s) were built without {GROUP_SOURCE} (an earlier layout: "
                         f"{', '.join(old[:5])}). Drop these tables, not the schema (its deploy record stays): {drop}; "
                         "then land again to rebuild them in the table-group layout.")
