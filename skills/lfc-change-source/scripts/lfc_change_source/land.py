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

from .cdc_log import H_OPERATION, H_VERSION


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



# a bronze table's change data feed as a change log row (bronze): insert -> create, update_postimage -> update (the
# pre-image is dropped by Bronze.changes_sql), delete -> delete
BRONZE_OPERATION = ("CASE _change_type WHEN 'insert' THEN 'create' WHEN 'update_postimage' THEN 'update' "
                    "ELSE 'delete' END")


def bronze_progress(log: str) -> str:
    """The table of each tenant's bronze table read through, <log>__bronze: a row a version landed through (destination,
    version, commit_us: the commit's time in microseconds since the epoch, which tells a recreated table's version 9 from
    the old one's, whatever the session's time zone)."""
    head, _, last = log.rpartition(".")
    return f"{head}.`{last.strip('`')}__bronze`"


def _progress_table(session, log: str) -> None:
    session.sql(f"CREATE TABLE IF NOT EXISTS {bronze_progress(log)} (destination STRING, version BIGINT, "
                "commit_us BIGINT, at TIMESTAMP) COMMENT 'lfc_change_source bronze: the bronze version each tenant table "
                "landed through'").collect()


def ensure_progress(session, log: str) -> None:
    """The log's bronze progress table, made if it isn't (CREATE IF NOT EXISTS): apply makes it with the log, so a reader
    before the first land finds it empty rather than missing."""
    _progress_table(session, log)


def landed_versions(session, log: str, destinations: list) -> dict:
    """{destination: (the bronze version landed through, its commit_us)}: the newest progress record written for each (the
    one a restart's recorded start made last, bronze_start, counts). Destinations with no record are left out."""
    if not destinations:
        return {}
    dl = ", ".join(_lit(d) for d in destinations)
    return {str(r[0]): (int(r[1]), r[2]) for r in session.sql(
        f"SELECT destination, max_by(version, at), max_by(commit_us, at) FROM {bronze_progress(log)} "
        f"WHERE destination IN ({dl}) GROUP BY destination").collect()}


def bronze_rows_sql(src, name: str, after, to) -> str:
    """One tenant's bronze changes after `after` up to `to` (both bronze versions) as change log rows: the destination
    <tenant>.<table>, the operation, the key as a JSON array of the key values as text, the whole event as JSON
    (cursor.sequence: lpad(version, 20) then o; data: the columns by name), the landing's name and the bronze table.
    An update's pre-image is a delete (the row's old key) unless the same commit writes its key again as a post-image
    (a same-key update: one upsert, no second version). The change feed is read twice (the pre-images and the post-images)."""
    from .contract import quote
    inner = src.changes_sql(after, to, pre=True)
    same = " AND ".join(f"p.{quote(k)} <=> c.{quote(k)}" for k in src.keys)
    feed = (f"SELECT * FROM ({inner}) c WHERE c._change_type <> 'update_preimage' OR NOT EXISTS (SELECT 1 FROM ({inner}) p "
            f"WHERE p._change_type = 'update_postimage' AND p._seq.v = c._seq.v AND {same})")
    key = "parse_json(to_json(array(" + ", ".join(f"CAST({quote(k)} AS STRING)" for k in src.keys) + ")))"
    data = ", ".join(f"{_lit(c)}, {quote(c)}" for c in src.columns)
    seq = "lpad(CAST(_seq.v AS STRING), 20, '0') || CAST(_seq.o AS STRING)"
    # timestamps keep their microseconds (to_json's default format keeps milliseconds)
    value = (f"parse_json(to_json(named_struct('cursor', named_struct('sequence', {seq}), 'data', named_struct({data})), "
             "map('timestampFormat', \"yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX\")))")
    return (f"SELECT {_lit(f'{src.name}.{src.table}')} AS destination, {BRONZE_OPERATION} AS operation, {key} AS key, "
            f"{value} AS value, {_lit(name)} AS gateway, {_lit(src.fq)} AS file FROM ({feed})")


def _history(session, fq: str, last: int) -> dict:
    """One scan of a Delta table's history (DESCRIBE HISTORY): its latest and oldest retained versions, the latest's
    commit time, and version `last`'s commit time (None when the table has no such version)."""
    r = session.sql(
        "SELECT max(version) AS latest, min(version) AS oldest, max_by(unix_micros(timestamp), version) AS latest_us, "
        f"max(CASE WHEN version = {last} THEN unix_micros(timestamp) END) AS last_us FROM (DESCRIBE HISTORY {fq})"
    ).collect()[0]
    return {"latest": int(r[0]), "oldest": int(r[1]), "latest_us": r[2],
            "last_us": None if r[3] is None else int(r[3])}


def _landed_state(h: dict, last: int, at) -> str:
    """"ok" (version `last` is the commit it was landed from: same commit time), "restarted" (the history starts again:
    version `last` is another commit, or gone while older versions remain), "trimmed" (log retention removed `last` and
    everything before it: the history is intact past it, so the rest is still read)."""
    if h["last_us"] is not None:
        return "ok" if int(h["last_us"]) == int(at) else "restarted"
    return "trimmed" if h["oldest"] > last else "restarted"


def _start_us(session, log: str, src, version: int) -> int:
    """The commit time of the version a start would be recorded at, after the checks a start needs: the log holds none of
    the tenant's table's rows (a restart's old rows would sort above the new ones), and the version is in the history."""
    dest = f"{src.name}.{src.table}"
    if session.sql(f"SELECT 1 FROM {log} WHERE destination = {_lit(dest)} LIMIT 1").collect():
        raise ValueError(f"{dest}: the log holds its rows: a start can't be recorded over them (a restart of a held table "
                         "needs its rows removed first: not built yet)")
    us = _history(session, src.fq, version)["last_us"]
    if us is None:
        raise ValueError(f"{dest}: no version {version} in its history")
    return us


def bronze_start(session, log: str, src, version: int) -> None:
    """Records the version a tenant's bronze table is landed from: the snapshot it was hydrated from. The next land reads
    after it. Refused over rows the log already holds (_start_us)."""
    us = _start_us(session, log, src, version)
    _progress_table(session, log)
    session.sql(f"INSERT INTO {bronze_progress(log)} (destination, version, commit_us, at) VALUES "
                f"({_lit(f'{src.name}.{src.table}')}, {version}, {us}, current_timestamp())").collect()


def bronze(session, log: str, name: str, sources: list) -> tuple:
    """Each tenant's bronze table's change data feed landed into the landing's change log (lfc_bronze.Bronze, name = the
    tenant, the table its source table name), per table: one INSERT of every tenant's rows of it, each tenant from the
    version its newest progress record (bronze_start, or a land's) says it landed through, up to its table's latest
    commit, then the progress written (a range with no rows moves it too). A tenant with no record is refused: its start
    is recorded first (bronze_start). A tenant whose table's history restarted (its landed version is another commit, or
    gone with older versions remaining: a full refresh or a recreated table) is held and named, not read. Returns (rows
    added, held destinations).

    Trade-off: every table is checked each round, one DESCRIBE HISTORY metadata read per tenant table (no batched
    read gives each table's latest version). A changed-table signal would save those reads, but flow_progress carries
    no dataset name on a Lakeflow Connect ingestion pipeline, so it can't name the tables that changed."""
    from .contract import Position
    from .lfc_bronze import KIND
    _progress_table(session, log)
    by_table: dict = {}
    for s in sources:
        by_table.setdefault(s.table, []).append(s)
    added, held = 0, []
    for table, group in sorted(by_table.items()):
        dests = [f"{s.name}.{table}" for s in group]
        landed = landed_versions(session, log, dests)
        parts, progress = [], []
        for s, d in zip(group, dests):
            if d not in landed:
                raise ValueError(f"{d}: no start recorded: its snapshot version is recorded first (land.bronze_start)")
            last, at = landed[d]
            h = _history(session, s.fq, last)
            state = _landed_state(h, last, at)
            if state == "restarted":
                held.append(d)
                continue
            if state == "trimmed" and last + 1 < h["oldest"]:
                raise ValueError(f"{d}: its change feed is trimmed past version {last} (oldest {h['oldest']}): hydrate the "
                                 "tenant's table again")
            latest = h["latest"]
            if latest < last:
                held.append(d)
                continue
            if latest == last:
                continue
            parts.append(bronze_rows_sql(s, name, Position(KIND, str(last)), Position(KIND, str(latest))))
            progress.append((d, latest, h["latest_us"]))
        if parts:
            rows = session.sql(f"INSERT INTO {log} (destination, operation, key, value, gateway, file) "
                               + " UNION ALL ".join(parts)).collect()
            added += _inserted(rows, "num_affected_rows") or 0
            session.sql(f"INSERT INTO {bronze_progress(log)} (destination, version, commit_us, at) VALUES "
                        + ", ".join(f"({_lit(d)}, {v}, {us}, current_timestamp())" for d, v, us in progress)).collect()
    return added, held


def bronze_hydrate(session, snapshot: str, sources: list, versions: dict, log: str) -> int:
    """A table's snapshot from its tenants' bronze tables, each read at its own version: one CREATE OR REPLACE of the
    union of every tenant's rows (the tenant in _source), then each tenant's start recorded at its version (bronze_start),
    so the land reads the changes after it. Every check comes before the snapshot is written: one source table, the same
    columns for every tenant (the union is by place), each version in its table's history, and no rows of a tenant in the
    log (a held tenant's restart is not hydrated yet: its old rows would need removing first). sources: lfc_bronze.Bronze
    of one table, each named by its tenant; versions: {tenant: version}. Returns the snapshot's row count."""
    from .contract import quote
    if len({s.table for s in sources}) != 1:
        raise ValueError("bronze_hydrate: one table's tenants (one source table each)")
    if len({tuple(s.columns) for s in sources}) != 1:
        raise ValueError("bronze_hydrate: the tenants' columns differ: a snapshot is one column list, by place")
    for s in sources:
        if s.name not in versions:
            raise ValueError(f"{s.name}: no version to hydrate from")
        _start_us(session, log, s, int(versions[s.name]))   # the checks a start needs, before anything is written
    parts = [f"SELECT {', '.join(quote(c) for c in s.columns)}, {_lit(s.name)} AS _source FROM {s.fq} "
             f"VERSION AS OF {int(versions[s.name])}" for s in sources]
    session.sql(f"CREATE OR REPLACE TABLE {snapshot} AS " + " UNION ALL ".join(parts)).collect()
    for s in sources:
        bronze_start(session, log, s, int(versions[s.name]))
    rows = session.sql(f"SELECT count(*) FROM {snapshot}").collect()
    return int(rows[0][0])
