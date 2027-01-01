"""gateway_staging: a Lakeflow Connect gateway's staging volume as a change source, read-only: the files the gateway
writes into the customer's own volume, read directly, with no ingestion pipeline in between. One folder for every table
of the gateway (shared). The layout (lfc-lakehouse-builder's references/gateway-staging.md):

  metadata/table_schemas/<table id>/target_schema.<n>.json   each table's columns: name, type, and the column id
  snapshot/<table id>/<snapshot time>/part_*.parquet         the snapshot, columns by id, with __sequence: its cursor
                                                             (empty for SQL Server change tracking: the change files
                                                             start before the snapshot); also qbc_checkpoint/ and
                                                             _spark_metadata/, not parquet: reads take *.parquet only
  cdc/<producer start>/<segment>                             JSON lines, one change each, every table's: table_id,
                                                             cursor.sequence, operation (INSERT, UPDATE, DELETE), data
                                                             (columns by id)

This is the layout of a gateway with table ids on. A gateway with them off lays staging out by name instead
(snapshot/<catalog>/<schema>/<table>/, metadata/general_table_schemas/), and for SQL Server change tracking it then
captures no changes (its event: "requires a non-null UOID"). schemas() says so rather than read it.

Positions are the gateway's cursor (`cursor.sequence`, text of fixed width: <commit LSN>-<counter>, so it sorts in
commit order). A snapshot's rows carry the cursor it was taken at, so the changes after a snapshot are exactly those
with a larger sequence. The newest snapshot of a table is the one read; target_schema.<n> with the largest n is the
table's current schema.

    from lfc_change_source import gateway_staging as gs
    tables = gs.schemas(spark, root)                  # one read of every table's schema file
    src = gs.Staging("lob_001", root, tables[("febar", "scale1_lob_001", "account")])
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

from .contract import DELETE, OP, SEQ, UPSERT, Position, Stats, order_sql, quote
from .fanin_state import NotStaged, not_yet

KIND = "cursor"
TYPES = {"INTEGER": "INT", "LONG": "BIGINT", "SHORT": "SMALLINT", "BYTE": "TINYINT"}
CHECKPOINT = "qbc_checkpoint"   # a snapshot folder's Spark checkpoint: not snapshot data (no __sequence), never read
NOT_CHECKPOINT = f"_metadata.file_path NOT LIKE '%/{CHECKPOINT}/%'"


def snapshot_folder(root: str, table_id: str, at: str) -> str:
    """A table's snapshot folder for <snapshot time> `at` (no trailing slash)."""
    return f"{root}/snapshot/{table_id}/{at}"


def token_path(root: str, table_id: str) -> str:
    """A table's snapshot token: the gateway's state for its snapshot (metadata/snapshot/table_tokens/<table id>.json)."""
    return f"{root}/metadata/snapshot/table_tokens/{table_id}.json"


def finished_snapshot(token: dict, root: str, table_id: str):
    """(folder, start position text) of a table's finished snapshot, from its token (token_path's JSON), or None while
    it isn't FINISHED (a snapshot folder without a finished token may still be written: it isn't read). The folder is
    <jobRequestTimestamp>; the position is the token's startCursor.sequence, "" when it has none (the caller then reads
    the rows' __sequence, or refuses)."""
    if token.get("state") != "FINISHED" or token.get("jobRequestTimestamp") is None:
        return None
    return (snapshot_folder(root, table_id, str(token["jobRequestTimestamp"])),
            (token.get("startCursor") or {}).get("sequence") or "")


def snapshot_files(root: str, table_id: str, at: str = "") -> str:
    """read_files(...) of a table's snapshot parquet: the folder `at` when known, else every snapshot folder of the table
    (its WHERE then takes NOT_CHECKPOINT: a checkpoint's files are not snapshot data)."""
    path = f"{snapshot_folder(root, table_id, at)}/" if at else f"{root}/snapshot/{table_id}/"
    return f"read_files('{path}', format => 'parquet', pathGlobFilter => '*.parquet')"


def sql_type(t: str) -> str:
    """A schema file's column type as a SQL type (DECIMAL(12, 2) -> DECIMAL(12,2), INTEGER -> INT)."""
    t = re.sub(r"\s+", "", t.upper())
    return TYPES.get(t, t)


def schemas(session, root: str) -> dict:
    """{(catalog, schema, table): {"id", "columns": [(name, SQL type, column id)], "keys", "gateway": root}}: every
    table's current schema file (the largest n), in one read of the metadata folder."""
    rows = session.sql(f"SELECT _metadata.file_path AS p, value FROM read_files('{root}/metadata/table_schemas/', "
                       "format => 'text', wholeText => true, recursiveFileLookup => true)").collect()
    latest: dict = {}
    for r in rows:
        m = re.search(r"/table_schemas/([^/]+)/target_schema\.(\d+)\.json$", r.p)
        if m and int(m.group(2)) >= latest.get(m.group(1), (-1, None))[0]:
            latest[m.group(1)] = (int(m.group(2)), r.value)
    if not latest and any("/general_table_schemas/" in r.p or r.p.endswith("/all_tables.json") for r in rows):
        raise ValueError(f"{root}: staging laid out by name, not by table id (no table_schemas/<table id>/"
                         "target_schema.<n>.json): the gateway runs with table ids off. Seen when its task came from "
                         "no ingestion pipeline; with table ids on and the tables snapshotted again, it's by id")
    out = {}
    for _, text in latest.values():
        out.update(parse_schema(text))
    for e in out.values():   # which gateway staged it: a member's tables from one gateway (flowthrough.one_gateway_a_member)
        e["gateway"] = root
    return out


def newest_snapshots(session, root: str) -> dict:
    """{table id: its newest snapshot folder (<snapshot time>)}: every table's snapshot folders, in one listing of the
    snapshot folder (file paths only); a table with no snapshot file yet left out, and a snapshot folder with no
    parquet file yet means no snapshot staged at all: {} (not an error)."""
    try:
        rows = session.sql(f"SELECT regexp_extract(path, '/snapshot/([^/]+)/([0-9]+)/', 1) AS id, "
                           f"max(regexp_extract(path, '/snapshot/([^/]+)/([0-9]+)/', 2)) AS at FROM read_files("
                           f"'{root}/snapshot/', format => 'binaryFile', pathGlobFilter => '*.parquet', "
                           "recursiveFileLookup => true) GROUP BY 1").collect()
    except Exception as e:  # noqa: BLE001  classified below: a folder with no file yet is not staged, the rest raise
        if not_yet(e):
            return {}
        raise
    return {r[0]: r[1] for r in rows if r[0] and r[1]}


def change_version(session, root: str):
    """The newest change version staged in a gateway's change files (SQL Server change tracking: the gateway's cursor
    sequence is the change version, a whole number), or None when no change file covers one yet (no cdc folder, or
    cursors that aren't change versions: CDC's LSN cursors)."""
    try:
        rows = session.sql("SELECT max(try_cast(cursor.sequence AS BIGINT)) FROM read_files("
                           f"'{root}/cdc/', format => 'json')").collect()
    except Exception as e:  # noqa: BLE001  no cdc folder or no change file yet: not staged; anything else raises
        if not_yet(e):
            return None
        raise
    return int(rows[0][0]) if rows and rows[0][0] is not None else None


FIRST = ""   # the position before every change (changes_sql: no lower bound)
POSITIONS_CHUNK = 50   # tables one snapshot_positions statement reads


def snapshot_positions(session, root: str, folders: dict, chunk: int = POSITIONS_CHUNK) -> dict:
    """{table id: Position}: the cursor each table's newest snapshot was taken at (folders: newest_snapshots'
    {table id: folder}), `chunk` tables a statement, each read from its newest folder only (one statement for a
    gateway's tables, where Staging.snapshot_position is one a table). The one column read is named (no schema
    inference of each table's files). A table whose snapshot has no rows gets empty_positions'; one whose rows carry no
    __sequence (NULL) is left out: it waits."""
    out, ids = {}, sorted(folders)
    for i in range(0, len(ids), chunk):
        q = " UNION ALL ".join(f"SELECT '{t}' AS id, CAST(max(__sequence) AS STRING) AS p, count(*) AS n FROM read_files("
                               f"'{root}/snapshot/{t}/{folders[t]}/', format => 'parquet', pathGlobFilter => '*.parquet', "
                               "schema => '__sequence STRING')"
                               for t in ids[i:i + chunk])
        try:
            rows = session.sql(q).collect()
        except Exception as e:  # noqa: BLE001  a snapshot folder not readable yet: its tables wait; the rest raise
            if not_yet(e):
                continue
            raise
        out.update({r[0]: Position(KIND, str(r[1])) for r in rows if r[1] is not None})
        out.update(empty_positions(session, root, {r[0]: folders[r[0]] for r in rows if r[1] is None and not r[2]}))
    return out


def _token_sql(root: str, table_id: str) -> str:
    return (f"SELECT '{table_id}' AS id, state, jobRequestTimestamp AS at, startCursor.sequence AS seq FROM read_files("
            f"'{token_path(root, table_id)}', format => 'json', "
            "schema => 'state STRING, jobRequestTimestamp STRING, startCursor STRUCT<sequence: STRING>')")


def empty_positions(session, root: str, folders: dict) -> dict:
    """{table id: Position} for tables whose newest snapshot folder (folders: {table id: folder}) has no rows, from
    their tokens in one statement: the token's start cursor when it is FINISHED for that folder (finished_snapshot),
    FIRST when it has none. No rows is not proof the snapshot is done (it may still be written), so a table whose token
    isn't FINISHED for that folder, or that has no token yet, is left out: it waits. One missing token fails the
    statement, so then each table's token is read on its own: only that table waits."""
    if not folders:
        return {}

    def read(ids):
        return session.sql(" UNION ALL ".join(_token_sql(root, t) for t in ids)).collect()
    try:
        rows = read(sorted(folders))
    except Exception as e:  # noqa: BLE001  a token not written yet: one statement a table, those without one wait
        if not not_yet(e):
            raise
        rows = []
        for t in sorted(folders):
            try:
                rows += read([t])
            except Exception as e1:  # noqa: BLE001
                if not not_yet(e1):
                    raise
    out = {}
    for tid, state, at, seq in rows:
        done = finished_snapshot({"state": state, "jobRequestTimestamp": at, "startCursor": {"sequence": seq}},
                                 root, tid)
        if done and done[0] == snapshot_folder(root, tid, folders[tid]):
            out[tid] = Position(KIND, done[1] or FIRST)
    return out


def parse_schema(text: str) -> dict:
    """One schema file (target_schema.<n>.json): {(catalog, schema, table): {"id", "columns": [(name, SQL type,
    column id)], "keys"}}."""
    out = {}
    for s in json.loads(text)["schemas"]:
        for t in s["tables"]:
            out[(s["catalog"], s["schema"], t["name"])] = {
                "id": t["uoid"], "keys": list((t.get("primaryKey") or {}).get("columns") or []),
                "columns": [(c["name"], sql_type(c["type"]), c["uoid"]) for c in t["columns"]]}
    return out


@dataclass
class Staging:
    name: str              # the source (the n:1 table's source column)
    root: str              # the gateway's staging folder: /Volumes/.../<gateway id>
    entry: dict            # schemas()'s entry for the table
    table: str = ""
    keys: list[str] = field(default_factory=list)
    shared: bool = True
    folder: str = ""       # the newest snapshot's folder (newest_snapshots), when known: read without looking for it

    def __post_init__(self):
        self.keys = self.keys or self.entry["keys"]
        self.columns = [c for c, _, _ in self.entry["columns"]]

    def _cols(self) -> str:
        return ", ".join(f"data.{quote(cid)}::{t} AS {quote(c)}" for c, t, cid in self.entry["columns"])

    @staticmethod
    def _seq(p: Position | None) -> str | None:
        if p is None:
            return None
        if p.kind != KIND:
            raise ValueError(f"a gateway staging position is a {KIND}, not {p.kind}")
        return p.value.replace("'", "")

    def snapshot_sql(self, at: Position | None = None) -> str:
        """The table's newest snapshot (its rows carry the cursor it was taken at: snapshot_position)."""
        cols = ", ".join(f"{quote(cid)}::{t} AS {quote(c)}" for c, t, cid in self.entry["columns"])
        tid = self.entry["id"]
        if self.folder:   # the newest folder known: one read of it
            return f"SELECT {cols}, '{UPSERT}' AS {OP} FROM {snapshot_files(self.root, tid, self.folder)}"
        newest = (f"SELECT max(regexp_extract(_metadata.file_path, '/snapshot/{tid}/([0-9]+)/', 1)) "
                  f"FROM {snapshot_files(self.root, tid)} WHERE {NOT_CHECKPOINT}")
        return (f"SELECT {cols}, '{UPSERT}' AS {OP} FROM {snapshot_files(self.root, tid)} WHERE {NOT_CHECKPOINT} "
                f"AND _metadata.file_path LIKE concat('%/', ({newest}), '/%')")

    def snapshot_position(self, session) -> Position:
        """The cursor the newest snapshot was taken at: the changes after it start there (the newest folder's, or every
        snapshot folder's when none is known: checkpoints left out either way)."""
        tid = self.entry["id"]
        where = "" if self.folder else f" WHERE {NOT_CHECKPOINT}"
        rows = session.sql(f"SELECT max(__sequence), count(*) FROM {snapshot_files(self.root, tid, self.folder)}"
                           f"{where}").collect()
        if rows[0][0] is not None:
            return Position(KIND, str(rows[0][0]))
        folder = (self.folder or newest_snapshots(session, self.root).get(tid)) if not rows[0][1] else None
        got = empty_positions(session, self.root, {tid: folder}) if folder else {}
        if tid not in got:   # rows with no __sequence, or an empty snapshot not FINISHED yet
            raise NotStaged(f"{tid}: its snapshot has no position yet")
        return got[tid]

    def changes_sql(self, after: Position | None, to: Position | None) -> str:
        """The table's changes after `after` up to `to` (None: from the first, to the latest); _seq: the cursor, then
        a delete before an insert at one cursor (an update of a keyless table is a DELETE and an INSERT)."""
        lo, hi = self._seq(after), self._seq(to)
        delete_op = "'DELETE'"   # the change file's operation literal
        where = [f"table_id.uoid = '{self.entry['id']}'"] + ([f"cursor.sequence > '{lo}'"] if lo else []) + \
                ([f"cursor.sequence <= '{hi}'"] if hi else [])
        return (f"SELECT {self._cols()}, CASE operation WHEN 'DELETE' THEN '{DELETE}' ELSE '{UPSERT}' END AS {OP}, "
                f"{order_sql('cursor.sequence', 'operation', delete_op)} "
                f"FROM read_files('{self.root}/cdc/', format => 'json') WHERE {' AND '.join(where)}")

    def watermark(self, session, kind: str | None = None) -> Position:
        """The newest cursor in any change file, or the table's newest snapshot when that's later (a snapshot taken
        after the last change): the gateway writes in commit order, so every earlier change of every table is in."""
        rows = session.sql(f"SELECT max(cursor.sequence) FROM read_files('{self.root}/cdc/', format => 'json')"
                           ).collect()
        newest = str(rows[0][0] or "")
        try:
            newest = max(newest, self.snapshot_position(session).value)
        except Exception:  # noqa: BLE001  no snapshot folder
            pass
        return Position(KIND, newest)

    def stats(self, session, after: Position | None) -> Stats:
        lo = self._seq(after)
        cut = f" AND cursor.sequence > '{lo}'" if lo else ""
        rows = session.sql(f"SELECT count(*), count(DISTINCT _metadata.file_path) FROM read_files('{self.root}/cdc/', "
                           f"format => 'json') WHERE table_id.uoid = '{self.entry['id']}'{cut}").collect()
        return Stats(int(rows[0][0]), None, int(rows[0][1]))


def _cursor(n: int, i: int = 0) -> str:
    """A cursor of the gateway's form: <LSN>-<counter>, fixed width."""
    return f"00000000/{n:08X}-{i:019x}"


def build(session, schema: str, snapshot: list, steps: list, columns: list[str], keys: list[str]):
    """The conformance scenario as a staging folder in a scratch volume (<schema>.lfc_change_source): a schema file,
    the snapshot as parquet (its __sequence the first cursor), then each step's changes as one change file, one
    cursor a step (a replacement: a DELETE and an INSERT at one cursor). Needs a session with a workspace client
    (session.w: lfc_change_source.engine.Warehouse) for the files."""
    cat, sch = schema.split(".", 1)
    session.sql(f"CREATE VOLUME IF NOT EXISTS {quote(cat)}.{quote(sch)}.lfc_change_source")
    root = f"/Volumes/{cat}/{sch}/lfc_change_source/staging"
    k, v = columns
    tid, cid = "T_conf", {k: "C_conf_1", v: "C_conf_2"}
    w = session.w
    try:
        _clear(w, root)   # a rerun starts empty
    except Exception:  # noqa: BLE001  not there yet
        pass
    target = {"schemas": [{"catalog": "conformance", "schema": "public", "tables": [{
        "name": "t", "uoid": tid, "primaryKey": {"columns": list(keys)},
        "columns": [{"name": k, "type": "INTEGER", "uoid": cid[k]}, {"name": v, "type": "STRING", "uoid": cid[v]}]}]}]}
    _put(w, f"{root}/metadata/table_schemas/{tid}/target_schema.0.json", json.dumps(target))
    snap_rows = " UNION ALL ".join(f"SELECT {a} AS {cid[k]}, '{b}' AS {cid[v]}, '{_cursor(0)}' AS __sequence, "
                                   "'INSERT' AS __operation" for a, b in snapshot)
    session.sql(f"INSERT OVERWRITE DIRECTORY '{root}/snapshot/{tid}/1000/' USING parquet {snap_rows}")
    for n, step in enumerate(steps, start=1):
        lines = []
        for i, (op, key, val) in enumerate(step):
            data = {cid[k]: key} | ({} if op == "delete" else {cid[v]: val})
            lines.append(json.dumps({"table_id": {"uoid": tid, "catalog": "conformance", "schema": "public",
                                                  "name": "t"}, "operation": op.upper(),
                                     "cursor": {"sequence": _cursor(n)}, "data": data}))
        _put(w, f"{root}/cdc/1/{n}", "\n".join(lines) + "\n")
    src = Staging("conformance", root, schemas(session, root)[("conformance", "public", "t")])
    return src, [Position(KIND, _cursor(n)) for n in range(len(steps) + 1)], None   # its snapshot_sql is its own


def _put(w, path: str, text: str) -> None:
    from ._rest import Rest
    Rest.of(w).upload(path, text.encode())


def _clear(w, root: str) -> None:
    """Remove a scratch staging folder's files, so a rerun starts empty."""
    from ._rest import Rest
    Rest.of(w).rm_tree(root, keep=True)
