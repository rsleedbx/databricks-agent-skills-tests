"""intake: every way a snapshot arrives, turned into the snapshot contract (docs/design-no-full-refresh.md): a Delta table
with the source's column names and types, which every silver cell reads (lfc_log_silver Table.snapshot_table,
zerobus-debezium-test's silver through _sources.yaml snapshot_table). Silver then reads tables only: no format, no
text decoding, no folder listing. One function a kind of arrival; each returns {"table", "rows", "seconds", "how"},
and "bytes" (the Delta table's size) when one statement reads it (tables(): none, a query a table at thousands).

  table(name)                 a Delta table already: a QBC pipeline's streaming table (qbc.py), the customer's own
  parquet_in_place(path, ...) CONVERT TO DELTA over Parquet files whose names and types are the source's: no copy
                              (an external location the workspace writes the Delta log to; the files must not change)
  files(path, fmt, ...)       any files read_files reads (Parquet, CSV with its options, JSON) copied once into a
                              table, each column typed as the source's (Debezium's text and number encodings decoded,
                              lfc_change_source.debezium): an export in a Volume, a changefeed's initial scan
  shared_files(path, fmt, ...) every source's files of one table (path/<_source>/...) copied once into one table, with
                              _source first: a table group's shared snapshot (silver reads each member by _source)
  gateway(staging, ...)       a gateway's snapshot in its staging (columns by id) copied once into a table by name,
                              with its position (the gateway's cursor at the snapshot: changes after it apply)
  remote_query(session, conn, ...) a source table read once through a UC connection's remote_query on the SQL
                              warehouse, typed as files() types (CockroachDB, PostgreSQL, ... : engines with a UC
                              connection type)
  jdbc(spark, connection, ...) our own read of a source table through a Unity Catalog JDBC connection (Spark's jdbc
                              source; the connection holds the login), after the source's position is read the same
                              way: the routing's provisional snapshot of a small table, kept as its real one

Every function takes a session with .sql() (a SQL warehouse: engine.Warehouse, or Spark) and runs once a snapshot.
A column is {"name", "type" (Databricks SQL), "kind" (a debezium.TEMPORAL kind or None), "precision"}.

    from lfc_change_source import intake
    got = intake.files(wh, "/Volumes/c/s/snapshot/orders/pg1", "csv", "`c`.`s_snap1`.`orders`", cols,
                       options={"header": "true"})
"""
from __future__ import annotations

import time

from . import debezium


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def quoted(name: str) -> str:
    """catalog.schema.table quoted part by part (a name already in backticks is kept)."""
    return name if "`" in name else ".".join(_q(x) for x in name.split("."))


def _lit(s: str) -> str:
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def value_sql(c: dict, have: set, binhex: bool = False) -> str:
    """A snapshot file's column as the source's type: its default (NULL) when the file lacks it, binary from hex
    text when binhex (a CSV export; Parquet holds binary as binary), temporal values decoded, the rest cast."""
    if c["name"] not in have:
        return f"CAST({c.get('default') or 'NULL'} AS {c['type']})"
    x = _q(c["name"])
    if c["type"].upper() == "BINARY" and binhex:
        return f"CASE WHEN typeof({x}) = 'binary' THEN CAST({x} AS BINARY) ELSE unhex(CAST({x} AS STRING)) END"
    if c.get("kind") == "char":   # a CHAR without its padding, as its changes are (debezium.typed)
        return f"rtrim(CAST({x} AS STRING))"
    if c.get("kind") in debezium.TEMPORAL:
        return debezium.decode(c["kind"], c["type"], c.get("precision"), f"CAST({x} AS STRING)")
    return f"CAST({x} AS {c['type']})"


# a snapshot table's comment, what Genie reads ({how}: how it arrived, _done's how): given in its CREATE
SNAPSHOT_COMMENT = ("lfc_change_source intake: one source table's snapshot ({how}), with the source's column names and "
                    "types, taken once. Every silver cell starts from it and applies the change log after its position "
                    "(_log_silver.snapshot_table names the one in use; snapshot_runs says how and when it was taken). "
                    "Not for queries: the silver table of the same name is the table's current rows.")


def _about(how: str) -> str:
    return _lit(SNAPSHOT_COMMENT.format(how=how))

def _rows(session, table: str) -> int:
    r = session.sql(f"SELECT count(*) FROM {table}").collect()
    return int(r[0][0]) if r else 0


DETAIL_SIZE = 10   # DESCRIBE DETAIL's sizeInBytes, by place (a warehouse's rows are lists)


def _bytes(session, table: str) -> int | None:
    """The Delta table's size in bytes (DESCRIBE DETAIL's sizeInBytes, compressed Parquet); None for what has none
    (a view, a table that isn't Delta)."""
    try:
        r = session.sql(f"DESCRIBE DETAIL {table}").collect()[0]
        v = r.asDict().get("sizeInBytes") if hasattr(r, "asDict") else r[DETAIL_SIZE]
        return None if v is None else int(v)
    except Exception:  # noqa: BLE001 -- a size is a record only
        return None


def _done(session, table: str, t0: float, how: str) -> dict:
    return {"table": table, "rows": _rows(session, table), "seconds": round(time.time() - t0, 1), "how": how,
            "bytes": _bytes(session, table)}


def table(session, name: str) -> dict:
    """A Delta table already (QBC's, the customer's): used as it is."""
    t0 = time.time()
    return _done(session, quoted(name), t0, "table")


COUNT_CHUNK = 100   # tables one count query takes


def tables(session, names: list) -> list:
    """Delta tables already (QBC's, jdbc's, remote_query's, the customer's), each used as it is: table()'s result for
    every one, their rows counted COUNT_CHUNK tables a query (a UNION ALL of counts), not a query a table."""
    t0, out = time.time(), {}
    q = [quoted(n) for n in names]
    for k in range(0, len(q), COUNT_CHUNK):
        part = q[k:k + COUNT_CHUNK]
        sql = " UNION ALL ".join(f"SELECT {_lit(t)} AS t, count(*) AS n FROM {t}" for t in part)
        for r in session.sql(sql).collect():
            out[r[0]] = int(r[1])
    took = round(time.time() - t0, 1)
    return [{"table": t, "rows": out.get(t), "seconds": took, "how": "table"} for t in q]


def _reader(path: str, fmt: str, options: dict | None) -> str:
    """read_files over the files; CSV and JSON as text (no type inference: digit strings like '0000001' would turn
    into numbers), typed afterwards by the source's columns (value_sql)."""
    if fmt in ("csv", "json"):
        options = {"inferColumnTypes": "false", **(options or {})}
    opts = "".join(f", {k} => {_lit(str(v).lower() if isinstance(v, bool) else v)}" for k, v in (options or {}).items())
    return f"read_files({_lit(path)}, format => {_lit(fmt)}, recursiveFileLookup => 'true'{opts})"


def _columns_of(session, reader: str) -> set:
    """The columns a reader gives (DESCRIBE QUERY: no data read)."""
    return {r[0] for r in session.sql(f"DESCRIBE QUERY SELECT * FROM {reader}").collect()
            if r[0] and not str(r[0]).startswith("#")}


def file_columns(session, path: str, fmt: str, options: dict | None = None) -> set:
    """The columns the files hold."""
    return _columns_of(session, _reader(path, fmt, options))


def _copy(session, reader: str, have: set, target: str, columns: list, binhex: bool = False, *, how: str) -> None:
    """A reader's rows copied once into `target`, each column typed as the source's (value_sql)."""
    sel = ", ".join(f"{value_sql(c, have, binhex)} AS {_q(c['name'])}" for c in columns)
    session.sql(f"CREATE OR REPLACE TABLE {target} COMMENT {_about(how)} AS SELECT {sel} FROM {reader}").collect()


def files(session, path: str, fmt: str, target: str, columns: list, options: dict | None = None,
          binhex: bool = False) -> dict:
    """Files copied once into `target`, typed as the source's (module doc). A folder with no files: an empty table."""
    t0, target = time.time(), quoted(target)
    cols = ", ".join(f"{_q(c['name'])} {c['type']}" for c in columns)
    try:
        have = file_columns(session, path, fmt, options)
    except Exception as e:   # no files there: the table at T had no rows
        if "CANNOT_INFER_EMPTY_SCHEMA" not in str(e) and "PATH_NOT_FOUND" not in str(e) and "not exist" not in str(e):
            raise
        session.sql(f"CREATE OR REPLACE TABLE {target} ({cols}) COMMENT {_about(f'no {fmt} files: empty')}").collect()
        return _done(session, target, t0, f"no {fmt} files: empty")
    _copy(session, _reader(path, fmt, options), have, target, columns, binhex, how=f"{fmt} files copied")
    return _done(session, target, t0, f"{fmt} files copied")


SHARED_COMMENT = ("lfc_change_source intake: one table's snapshot for every source that has it ({how}), each row's "
                  "source in _source (the folder its file was in), then the source's column names and types, taken "
                  "once. A table group's silver starts from it, each member from its own rows and position. Not for "
                  "queries: the silver table of the same name is the table's current rows.")


def shared_files(session, path: str, fmt: str, target: str, columns: list, options: dict | None = None,
                 binhex: bool = False, sources: list | None = None) -> dict:
    """Every source's files of one table, path/<_source>/..., copied once into one table `target`: _source (the
    folder under path each file is in) first, then each column typed as files() types it, clustered by _source; only
    the folders `sources` names (None: every one; a file in no source's folder has none and is left out). files()'s
    result and "by": {_source: rows}. No files at all: an empty table."""
    if sources is not None and not sources:
        raise ValueError(f"{path}: no sources to take")
    t0, target = time.time(), quoted(target)
    cols = ", ".join(f"{_q(c['name'])} {c['type']}" for c in columns)
    about = _lit(SHARED_COMMENT.format(how=f"{fmt} files copied"))
    read = _shared_reader(session, path, fmt, columns, options, binhex, sources)
    if read is None:   # no source had rows at T
        session.sql(f"CREATE OR REPLACE TABLE {target} (_source STRING, {cols}) CLUSTER BY (_source) "
                    f"COMMENT {about}").collect()
        return {**_done(session, target, t0, f"no {fmt} files: empty"), "by": {}}
    src, reader, sel = read
    only = f" WHERE {src} IN ({', '.join(_lit(x) for x in sources)})" if sources is not None else f" WHERE {src} <> ''"
    session.sql(f"CREATE OR REPLACE TABLE {target} CLUSTER BY (_source) COMMENT {about} AS "
                f"SELECT {src} AS _source, {sel} FROM {reader}{only}").collect()
    by = {r[0]: int(r[1]) for r in session.sql(f"SELECT _source, count(*) FROM {target} GROUP BY _source").collect()}
    whole = _reader(path, fmt, options)   # the table's every file: one outside a source's folder is in no glob
    if not by and session.sql(f"SELECT 1 FROM {whole} WHERE {src} = '' LIMIT 1").collect():   # no source folder
        raise ValueError(f"{path}: rows in files that aren't in a source's folder (<table>/<_source>/): files "
                         "directly in the table's folder, or paths that spell the table's folder otherwise")
    took = round(time.time() - t0, 1)   # the copy's own time: the size read after it isn't the load's
    return {"table": target, "rows": sum(by.values()), "seconds": took, "how": f"{fmt} files copied, shared",
            "by": by, "bytes": _bytes(session, target)}


GLOB_SAFE = r"[A-Za-z0-9_.$-]+"   # folder names a {a,b} glob takes as they are


def folders_glob(path: str, folders: list | None) -> str:
    """path/{a,b,...}: only those folders under path (a source master holds more sources than a run takes); path
    itself when no folders are named or a name isn't glob-safe (the WHERE on _source still takes only them)."""
    import re
    if not folders or not all(re.fullmatch(GLOB_SAFE, f) for f in folders):
        return path
    return f"{path.rstrip('/')}/{{{','.join(folders)}}}"


def _shared_reader(session, path: str, fmt: str, columns: list, options: dict | None, binhex: bool,
                   folders: list | None = None):
    """(the _source of a row, from its file's folder under path; the files' reader; the columns typed as files()
    types them) for path/<_source>/... files, of the folders named only when given; None: no files there."""
    import re
    leaf = path.rstrip("/").rsplit("/", 1)[-1]   # the folder after the path's last /<table>/ (a URI's own spelling)
    path = folders_glob(path, folders)
    try:
        have = file_columns(session, path, fmt, options)
    except Exception as e:
        if "CANNOT_INFER_EMPTY_SCHEMA" not in str(e) and "PATH_NOT_FOUND" not in str(e) and "not exist" not in str(e):
            raise
        return None
    src = f"regexp_extract(_metadata.file_path, {_lit('.*/' + re.escape(leaf) + '/([^/]+)/')}, 1)"
    return src, _reader(path, fmt, options), ", ".join(f"{value_sql(c, have, binhex)} AS {_q(c['name'])}"
                                                       for c in columns)


def replace_source(session, path: str, fmt: str, target: str, columns: list, source: str,
                   options: dict | None = None, binhex: bool = False) -> dict:
    """One source's rows in a shared snapshot table `target` (shared_files') replaced by its files in
    path/<source>/... (taken again, at a later T), one atomic INSERT ... REPLACE WHERE _source: the other sources'
    rows aren't touched. No files: its rows deleted (it has none at that T). {table, rows (its rows now), seconds,
    how, deleted (its rows before), others (the other sources' rows, after)}."""
    t0, target, lit = time.time(), quoted(target), _lit(source)
    before = session.sql(f"SELECT count_if(_source = {lit}), count_if(_source <> {lit}) FROM {target}").collect()[0]
    read = _shared_reader(session, path, fmt, columns, options, binhex)
    if read is None:
        session.sql(f"DELETE FROM {target} WHERE _source = {lit}").collect()
    else:
        src, reader, sel = read
        session.sql(f"INSERT INTO {target} REPLACE WHERE _source = {lit} SELECT {lit} AS _source, {sel} "
                    f"FROM {reader} WHERE {src} = {lit}").collect()
    after = session.sql(f"SELECT count_if(_source = {lit}), count_if(_source <> {lit}) FROM {target}").collect()[0]
    return {"table": target, "rows": int(after[0]), "seconds": round(time.time() - t0, 1),
            "how": f"{fmt} files, {source}'s rows replaced" if read else f"no {fmt} files: {source}'s rows deleted",
            "deleted": int(before[0]), "others": int(after[1]), "others_before": int(before[1])}


def remote_query(session, connection: str, database: str, source_table: str, target: str, columns: list,
                 option: str = "database") -> dict:
    """A source table read once through a UC connection's remote_query (SELECT * of it, on the session's SQL
    warehouse) into `target`, typed as the source's like files(): the source's values arrive typed, and a temporal
    one goes through its text (a TIME arrives as a timestamp on 1970-01-01: its time of day). source_table: as the
    source names it, quoted ("public"."orders"). option: the argument database goes in (Oracle's: service_name, its
    PDB). A replay read: no position of its own (the change capture runs first, and its log replays over the rows
    read)."""
    t0, target = time.time(), quoted(target)
    reader = (f"remote_query({_lit(connection)}, {option} => {_lit(database)}, "
              f"query => {_lit(f'SELECT * FROM {source_table}')})")
    _copy(session, reader, _columns_of(session, reader), target, columns, how=f"remote_query through {connection}")
    return _done(session, target, t0, f"remote_query through {connection}")


def parquet_in_place(session, path: str, target: str) -> dict:
    """Parquet with the source's names and types made a Delta table where it is (no copy), named `target`."""
    t0, target = time.time(), quoted(target)
    session.sql(f"CONVERT TO DELTA parquet.`{path}`").collect()
    session.sql(f"CREATE TABLE IF NOT EXISTS {target} USING DELTA COMMENT {_about('parquet converted in place')} "
                f"LOCATION {_lit(path)}").collect()
    return _done(session, target, t0, "parquet converted in place")


def gateway(session, staging, target: str, position=None, measure: bool = True) -> dict:
    """A gateway's snapshot in its staging (gateway_staging.Staging: columns by id) copied once into `target`, by name.
    position: the snapshot's position when the caller read it already (gateway_staging.snapshot_positions), else
    read here. measure: False leaves out the row count and size (two statements a table) for a caller that keeps
    neither."""
    t0, target = time.time(), quoted(target)
    cols = ", ".join(_q(c) for c in staging.columns)
    session.sql(f"CREATE OR REPLACE TABLE {target} COMMENT {_about('gateway snapshot copied')} AS SELECT {cols} FROM "
                f"({staging.snapshot_sql()})").collect()
    done = _done(session, target, t0, "gateway snapshot copied") if measure else \
        {"table": target, "rows": None, "seconds": round(time.time() - t0, 1), "how": "gateway snapshot copied",
         "bytes": None}
    # its position: the gateway's cursor the snapshot was taken at; its changes are the log's after it
    return {**done, "position": position if position is not None else staging.snapshot_position(session)}


# the source's position now, as a change log's position kind reads it (cdc_log SEQUENCES): read just before a jdbc()
# snapshot, so the log's changes at or after it apply over the snapshot
POSITION_NOW = {"lsn": "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::BIGINT AS p"}


def jdbc(spark, connection: str, source_table: str, target: str, kind: str | None = "lsn",
         options: dict | None = None) -> dict:
    """A source table read through the UC JDBC `connection` (SELECT * of it, Spark's jdbc source) into `target`
    (replaced), with the source's position of `kind` read through it just before (POSITION_NOW). kind None: no
    position, for a snapshot taken after the change capture has landed a change (qbc's order: later changes win), and
    for an engine with no position query here. source_table: as the source names it (schema.table); options: more of
    Spark's jdbc options the connection allows (numPartitions, ...)."""
    if kind is not None and kind not in POSITION_NOW:
        raise ValueError(f"intake.jdbc: no position query for {kind!r} yet ({', '.join(POSITION_NOW)})")
    t0, target = time.time(), quoted(target)
    rd = lambda: spark.read.format("jdbc").option("databricks.connection", connection)  # noqa: E731
    pos = rd().option("query", POSITION_NOW[kind]).load().collect()[0][0] if kind else None
    df = rd().option("dbtable", source_table)
    for k, v in (options or {}).items():
        df = df.option(k, v)
    df.load().write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    spark.sql(f"COMMENT ON TABLE {target} IS {_about(f'jdbc read of {source_table}')}")   # a write keeps none
    got = _done(spark, target, t0, f"jdbc read of {source_table}")
    return {**got, "position": {"kind": kind, "value": str(pos)}} if kind else got
