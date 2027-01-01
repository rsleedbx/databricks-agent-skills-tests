"""land: a Lakeflow Connect gateway's change files into one append-only Delta change log, the shape a Debezium change
log through Zerobus has (cdc_log), so every gateway and every Debezium source is read the same way. The gateway only
writes files; landing copies each new file once (COPY INTO records the files it loaded), every gateway into the same
log, each event as it is (VARIANT):

  destination   <catalog>.<schema>.<table>, from the event's table_id
  operation     create, update or delete (the gateway's INSERT, UPDATE, DELETE, in Debezium's words; REPLACE, a SQL Server
                change-tracking gateway's insert or upsert, is an update)
  key           the key's values as a JSON array of text, in key order (gateway_keys: each table's key columns by
                id, from its schema files), or NULL when landed without them; a gateway event's data holds the
                columns
  value         the whole event: table_id, cursor.sequence, operation, data (columns by id)
  gateway, file where it came from

    from lfc_change_source import land
    land.ensure_log(spark, "`<catalog>`.`ctl`.`cdc_log`")
    land.gateway(spark, "/Volumes/.../<gateway id>", "`<catalog>`.`ctl`.`cdc_log`", "sales_gw_1")   # rows added

The log carries changes only: a gateway's snapshot goes to a Delta table of its own (intake.gateway), never into
the log (docs/design-no-full-refresh.md).

A CockroachDB changefeed (format='json', updated, resolved) into object storage or a Volume, one folder a table
(<date>/<files>.ndjson and <time>.RESOLVED), lands the same way (land.changefeed): the key as an object by the key
columns' names (the event's key is an array in key order), operation delete when the event has no after image,
create when its before image is null (an insert, with diff), else update (without diff an insert is an update too:
a keyless table then needs before images, or it misses its inserts); each RESOLVED file is one row, operation resolved, its position in value:resolved. Use format='json', not
parquet: CockroachDB's parquet writer fills a DECIMAL column with the number's text, so readers get wrong numbers.
Use initial_scan = 'no' on that changefeed: the table's snapshot comes from a snapshot method into a table (qbc, or an
initial_scan = 'only' export through intake.files); an initial scan here would land every row as an update.
"""
from __future__ import annotations


def ensure_log(session, log: str, cdf: bool = False) -> None:
    """The change log, clustered by destination so one table's read skips the others' files. cdf: a gateway's log, which
    carries the change data feed the version bound reads (cdc_log.create_props)."""
    from .cdc_log import LOG_COMMENT, LOG_COMMENTS, create_props
    from .comments import columns_sql, sq
    cols = columns_sql([("destination", "STRING"), ("operation", "STRING"), ("key", "VARIANT"), ("value", "VARIANT"),
                        ("gateway", "STRING"), ("file", "STRING")], LOG_COMMENTS)
    session.sql(f"CREATE TABLE IF NOT EXISTS {log} ({cols}) CLUSTER BY (destination){create_props(cdf)} "
                f"COMMENT '{sq(LOG_COMMENT)}'")


WRITES = ("WRITE", "COPY INTO", "MERGE", "STREAMING UPDATE", "CREATE TABLE AS SELECT", "REPLACE TABLE AS SELECT")
# DESCRIBE HISTORY's columns read here: version and operation by place (the first and fifth everywhere). Where
# operationMetrics sits differs (12 in Delta's own list, 13 on a Unity Catalog table, which adds a column before it),
# so it is found by what it holds: the row's one JSON object of num* counts (_metrics).
H_VERSION, H_OPERATION = 0, 4


def _metrics(row) -> dict:
    """A DESCRIBE HISTORY row's operationMetrics, wherever it sits: the cell that is (or parses as) an object whose
    keys are num* counts; {} when there's none."""
    import json
    for x in list(row)[H_OPERATION + 1:]:
        if isinstance(x, dict):
            m = x
        elif isinstance(x, str) and x.startswith("{") and '"num' in x:
            try:
                m = json.loads(x)
            except ValueError:
                continue
        else:
            continue
        if m and all(str(k).startswith("num") for k in m):
            return m
    return {}


def log_version(session, log: str) -> int | None:
    """The change log's latest version (its history), None when it has none: where a landing's count starts."""
    rows = session.sql(f"DESCRIBE HISTORY {log} LIMIT 1").collect()
    return int(rows[0][H_VERSION]) if rows else None


def landed(session, log: str, after: int | None) -> dict:
    """What was written into the change log after version `after` (its history: every write, not OPTIMIZE's
    rewrites): {"rows", "bytes", "commits"}, bytes as Delta wrote them (compressed Parquet)."""
    out = {"rows": 0, "bytes": 0, "commits": 0}
    for r in session.sql(f"DESCRIBE HISTORY {log}").collect():
        if (after is not None and int(r[H_VERSION]) <= after) or r[H_OPERATION] not in WRITES:
            continue
        m = _metrics(r)
        out["rows"] += int(m.get("numOutputRows") or m.get("numTargetRowsInserted") or 0)
        out["bytes"] += int(m.get("numOutputBytes") or m.get("numTargetBytesAdded") or 0)
        out["commits"] += 1
    return out


def _lit(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


# a gateway event (VARIANT column `event`) as a change log row: the same for COPY INTO (gateway) and Auto Loader
# (autoloader.gateway_stream)
GATEWAY_DESTINATION = ("concat_ws('.', event:table_id.catalog::STRING, event:table_id.schema::STRING, "
                       "event:table_id.name::STRING)")
GATEWAY_OPERATION = ("CASE event:operation::STRING WHEN 'INSERT' THEN 'create' WHEN 'UPDATE' THEN 'update' "
                     "WHEN 'REPLACE' THEN 'update' WHEN 'DELETE' THEN 'delete' END")


def gateway_keys(entries: dict) -> dict:
    """{table id: [its key columns' ids, in key order]} from gateway_staging.schemas()'s entries (keyless tables
    left out)."""
    out = {}
    for e in entries.values():
        ids = {c: cid for c, _, cid in e["columns"]}
        if e["keys"]:
            out[e["id"]] = [ids[k] for k in e["keys"]]
    return out


def gateway_key_sql(keys: dict | None, event: str = "event") -> str:
    """A gateway event's key as a VARIANT (a JSON array of each key column's value as text), from `keys`
    (gateway_keys) by the event's table id: one expression for every table (a map literal, no branch a table), the
    same text for a snapshot row and a change of the same key. NULL with no keys, or for a table not in them. Column
    ids are letters, digits and underscores, so a plain $.<id> path needs no quoting."""
    if not keys:
        return "CAST(NULL AS VARIANT)"
    m = "map(" + ", ".join(f"{_lit(t)}, array({', '.join(_lit(c) for c in cols)})" for t, cols in keys.items()) + ")"
    return (f"parse_json(to_json(transform({m}[{event}:table_id.uoid::STRING], c -> "
            f"variant_get({event}:data, concat('$.', c), 'string'))))")


def backfill_keys(session, log: str, name: str, keys: dict) -> int | None:
    """Fill the key of this gateway's rows landed without one (before gateway_keys): one UPDATE; rows changed. A
    streaming reader of the log fails on it (DELTA_SOURCE_TABLE_IGNORE_CHANGES) unless it reads with
    skipChangeCommits (lfc-log-silver's AUTO CDC pipeline does): run it before such readers start, or with that."""
    rows = session.sql(f"UPDATE {log} SET key = {gateway_key_sql(keys, 'value')} WHERE gateway = {_lit(name)} AND "
                       "key IS NULL AND operation <> 'resolved'").collect()
    return _inserted(rows, "num_affected_rows")


def gateway(session, root: str, log: str, name: str, only: list | None = None, keys: dict | None = None) -> int | None:
    """The gateway's change files not landed before into the log; the rows added. only: the tables
    (<catalog>.<schema>.<table>, any spelling) whose events go to this log: one gateway's events split between logs
    (a table's own log, lfc-routing), each log listing its own tables, read once a file and table (a ledger,
    <log>__scanned). A log takes either every table (no only) or a list: no "every table but" form, which would have
    to read every change file for the tables it holds (lfc-routing's ingest lists each log's tables). keys
    (gateway_keys): each row's key filled in (silver's shared groups need it)."""
    if only:   # COPY INTO takes no WHERE: a filtered landing reads only what it hasn't read for its tables
        return _filtered(session, log, gateway_key_sql(keys), name, f"{root}/cdc/", only)
    return _copy(session, log, GATEWAY_DESTINATION, GATEWAY_OPERATION, gateway_key_sql(keys), name, f"{root}/cdc/",
                 "*/*")


def gateway_keyed(session, root: str, log: str, name: str, only: list | None = None) -> int | None:
    """gateway() with each table's keys from the gateway's own schema files, into a log made if missing: what a
    producer lands each round. A staging laid out by name (no table ids to key by) lands without keys. The rows added."""
    from . import gateway_staging
    ensure_log(session, log, cdf=True)
    try:
        keys = gateway_keys(gateway_staging.schemas(session, root))
    except ValueError:   # laid out by name: no keys (only shared groups need them)
        keys = None
    return gateway(session, root, log, name, only, keys=keys)


# a changefeed event's operation: a RESOLVED mark; a delete (no after image); with diff, an insert (its before image
# null: create); else an update (without diff an insert too: the event doesn't say)
CHANGEFEED_OPERATION = ("CASE WHEN event:resolved IS NOT NULL THEN 'resolved' "
                        "WHEN event:after IS NULL OR is_variant_null(event:after) THEN 'delete' "
                        "WHEN event:before IS NOT NULL AND is_variant_null(event:before) THEN 'create' ELSE 'update' END")


def _changefeed_key(keys: list[str]) -> str:
    key = ", ".join(f"{_lit(k)}, event:key[{i}]" for i, k in enumerate(keys))
    return f"to_variant_object(named_struct({key}))"


def changefeed(session, root: str, log: str, destination: str, keys: list[str], name: str) -> int | None:
    """A CockroachDB changefeed's files (format='json') for one table, not landed before, into the log; the rows
    added. destination: <database>.<schema>.<table>; keys: the primary key's columns in order."""
    return _copy(session, log, _lit(destination), CHANGEFEED_OPERATION,
                 f"CASE WHEN event:key IS NOT NULL THEN {_changefeed_key(keys)} END", name, f"{root}/",
                 "*/*{.ndjson,.RESOLVED}")


def changefeeds(session, root: str, log: str, tables: dict, name: str) -> int | None:
    """Several tables' changefeed files under root, one folder a table (root/<folder>/<date>/<file>), not landed
    before, into the log in one COPY INTO (a table's own: changefeed): each file's table from its folder. tables:
    {folder: (destination, the primary key's columns in order)}; another folder under root is left alone. The rows
    added."""
    if not tables:
        return 0
    folder = "element_at(split(_metadata.file_path, '/'), -3)"
    dest = "CASE " + " ".join(f"WHEN {folder} = {_lit(f)} THEN {_lit(d)}" for f, (d, _) in tables.items()) + " END"
    key = ("CASE WHEN event:key IS NULL THEN NULL " +
           " ".join(f"WHEN {folder} = {_lit(f)} THEN {_changefeed_key(k)}" for f, (_, k) in tables.items()) + " END")
    return _copy(session, log, dest, CHANGEFEED_OPERATION, key, name, f"{root}/",
                 "{" + ",".join(tables) + "}/*/*{.ndjson,.RESOLVED}")




def trim(session, log: str, destinations, kind: str, upto: str | None) -> int | None:
    """The log's change events of `destinations` at or before position `upto` (a position kind of cdc_log
    SEQUENCES) deleted: safe once each of those tables has a checkpoint at `upto` or later (lfc_log_silver
    silver.checkpoint) and every reader of them keeps a position at or after it. One statement for every table
    checkpointed at that position; destinations {destination: its position} (upto None): each up to its own, still one
    statement (a table group's members). Resolved marks stay. The rows deleted."""
    from .cdc_log import SEQUENCES
    if not destinations:
        return 0
    rows = session.sql(f"DELETE FROM {log} WHERE destination IN ({', '.join(_lit(d) for d in destinations)}) "
                       f"AND operation <> 'resolved' AND {SEQUENCES[kind]} <= {_cut(destinations, kind, upto)}").collect()
    return _inserted(rows, "num_affected_rows") if rows else None


def _cut(destinations, kind: str, upto: str | None) -> str:
    """trim's and compact's bound as SQL over a log row: `upto`'s literal, or with destinations {destination: its
    position} each row's own destination's (one literal when they're all one)."""
    from .cdc_log import TEXT
    lit = (lambda v: _lit(v)) if kind in TEXT else (lambda v: str(int(v)))
    if not isinstance(destinations, dict):
        return lit(upto)
    ups = set(destinations.values())
    if len(ups) == 1:
        return lit(next(iter(ups)))
    return "try_element_at(map(" + ", ".join(f"{_lit(d)}, {lit(v)}" for d, v in destinations.items()) + "), destination)"


def compact(session, log: str, destinations, kind: str, upto: str | None) -> int | None:
    """Each key's change events of `destinations` at or before position `upto` deleted but its last there (a delete
    kept, as the last): a current-state reader (a view, a MERGE) reading up to `upto` or later gets the same rows,
    and the log keeps one event a changed key. Not for a table whose every version is read (history) or a stream
    reading the log. Events sharing a key's last position stay; keyless events and resolved marks stay. One MERGE for
    every table compacted at that position; destinations {destination: its position} (upto None): each up to its
    own, still one MERGE (a table group's members, as trim). The rows deleted."""
    import re

    from .cdc_log import SEQUENCES
    if not destinations:
        return 0
    seq, tseq = SEQUENCES[kind], re.sub(r"\bvalue:", "t.value:", SEQUENCES[kind])
    last = (f"SELECT destination AS d, to_json(key) AS k, max({seq}) AS m FROM {log} WHERE destination IN "
            f"({', '.join(_lit(d) for d in destinations)}) AND operation <> 'resolved' AND key IS NOT NULL AND "
            f"{seq} <= {_cut(destinations, kind, upto)} GROUP BY destination, to_json(key) HAVING count(*) > 1")
    rows = session.sql(f"MERGE INTO {log} t USING ({last}) s ON t.destination = s.d AND to_json(t.key) = s.k AND "
                       f"t.operation <> 'resolved' AND {tseq} < s.m WHEN MATCHED THEN DELETE").collect()
    return _inserted(rows, "num_deleted_rows") if rows else None


def _inserted(rows, field: str = "num_inserted_rows") -> int | None:
    try:
        return int(rows[0].asDict().get(field)) if rows else 0
    except Exception:  # noqa: BLE001  a session that doesn't return the counts
        return None


def _copy(session, log: str, destination: str, operation: str, key: str, name: str, src: str, pattern: str):
    """One COPY INTO of a transport's JSON files into the log, each event as it is (VARIANT): the rows added."""
    cols = (f"{destination} AS destination, {operation} AS operation, {key} AS key, event AS value, "
            f"{_lit(name)} AS gateway, _metadata.file_path AS file")
    rows = session.sql(
        f"COPY INTO {log} FROM (SELECT {cols} FROM '{src}') "
        f"FILEFORMAT = JSON PATTERN = '{pattern}' FORMAT_OPTIONS ('singleVariantColumn' = 'event')").collect()
    return _inserted(rows)


SETTLE_S = 10   # a change file modified this recently may still be written: the next round takes it
BATCH = 200     # files a statement reads


def _bare(path: str) -> str:
    return path.removeprefix("dbfs:")


def ledger(log: str) -> str:
    """The table of what a filtered landing into `log` has read: <log>__scanned, a row a change file and table (its
    rows landed, or none in that file)."""
    head, _, last = log.rpartition(".")
    return f"{head}.`{last.strip('`')}__scanned`"


def _files(session, src: str, now_ms: float) -> list:
    """Every change file under src (<root>/cdc/: a folder a producer run, its files numbered), by LIST: metadata
    only, no file read; the ones modified in the last SETTLE_S seconds left for the next round, and hidden ones (a
    name starting with _ or .: a writer's _SUCCESS, _committed_*, _started_*, which COPY INTO skips too)."""
    out = []
    for d in session.sql(f"LIST '{src}'").collect():
        if not str(d[0]).endswith("/"):
            continue
        out += [_bare(str(f[0])) for f in session.sql(f"LIST '{d[0]}'").collect()
                if not str(f[0]).endswith("/") and not str(f[0]).rsplit("/", 1)[-1].startswith(("_", "."))
                and int(f[3] or 0) <= now_ms - SETTLE_S * 1000]
    return sorted(out)


def _filtered(session, log: str, key: str, name: str, src: str, only: list) -> int:
    """A filtered landing, read once a file and table: the change files listed (_files); each read only for the
    tables of `only` it hasn't been read for (the ledger's (file, table) rows, or the log's own rows of that table
    from it: a round stopped before recording stays safe), so a table added to `only` later gets every file read for
    it once; files needing the same tables read together in batches of BATCH, then recorded (gateway() turns a skip
    into this list). The rows added."""
    import time
    led = ledger(log)
    session.sql(f"CREATE TABLE IF NOT EXISTS {led} (gateway STRING, file STRING, tbl STRING, at TIMESTAMP) COMMENT "
                "'lfc_change_source land: each change file and table a filtered landing into this log has read'").collect()
    if "tbl" not in {str(r[0]) for r in session.sql(f"DESCRIBE TABLE {led}").collect()}:   # a ledger of a file a row
        session.sql(f"ALTER TABLE {led} ADD COLUMNS (tbl STRING)").collect()   # its rows no table's: read again once
    dest = f"lower({GATEWAY_DESTINATION})"
    want = sorted({t.lower() for t in only})
    wl = ", ".join(_lit(t) for t in want)
    done = {(_bare(str(r[0])), str(r[1])) for r in session.sql(
        f"SELECT file, tbl FROM {led} WHERE gateway = {_lit(name)} AND tbl IN ({wl}) "
        f"UNION SELECT DISTINCT file, lower(destination) FROM {log} WHERE gateway = {_lit(name)} AND file IS NOT "
        f"NULL AND lower(destination) IN ({wl})").collect()}
    groups: dict = {}   # the tables a file still needs -> the files
    for f in _files(session, src, time.time() * 1000):
        need = tuple(t for t in want if (f, t) not in done)
        if need:
            groups.setdefault(need, []).append(f)
    cols = (f"{GATEWAY_DESTINATION} AS destination, {GATEWAY_OPERATION} AS operation, {key} AS key, event AS value, "
            f"{_lit(name)} AS gateway, _metadata.file_path AS file")
    added = 0
    for need, files in sorted(groups.items()):
        where = f" WHERE {dest} IN ({', '.join(_lit(t) for t in need)})"
        for i in range(0, len(files), BATCH):
            part = files[i:i + BATCH]
            reads = " UNION ALL ".join(f"SELECT {cols} FROM read_files('{f}', format => 'json', singleVariantColumn => "
                                       f"'event'){where}" for f in part)
            added += _inserted(session.sql(f"INSERT INTO {log} {reads}").collect()) or 0
            session.sql(f"INSERT INTO {led} (gateway, file, tbl, at) VALUES " + ", ".join(
                f"({_lit(name)}, {_lit(f)}, {_lit(t)}, current_timestamp())" for f in part for t in need)).collect()
    return added
