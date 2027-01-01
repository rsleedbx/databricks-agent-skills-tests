"""silver: a typed silver table per source table from a change source (lfc-change-source: the shared change log a
gateway, Debezium or a changefeed lands into), SCD type 1.

A table's code path follows two things only, its silver method and where its snapshot is:

                     shared (a group)   view (at read)   merge (each round)   auto_cdc (continuous)
  snapshot in log           0                 1                  2                     3
  snapshot in place         -                 4                  5                     6

Every method reads the table's current rows the same way, the source's current_sql (the snapshot wherever it is, then
each key's last change after it), so every cell gives the same table. routing.py's classes only pick a cell (and,
for merge, whether to skip a round with no change); no class name appears here.

  shared    a group of small tables in one table, <schema>._latest_merged_<group> (destination, k: the key the landing
            filled in, data VARIANT: the event's row), and a typed view a table over it: one MERGE a round for the
            whole group, from one kept position (a statement has a fixed floor of seconds; a warehouse runs a few a
            second). The tables share one log and one transport, and need keys in the log
  view      CREATE VIEW over the current rows: no work a round
  merge     build: CREATE TABLE from the current rows, kept at the run's position (in <schema>._log_silver);
            apply: one MERGE a table of each key's last change after its kept position; only_changed skips a table
            with no event past it (one grouped query for all)
  auto_cdc  auto_cdc_tables: the lists for pipelines/auto_cdc_from_log.py (a snapshot in place: a one-time flow)

    from lfc_log_silver import silver
    tables = {"orders": silver.Table(src, "merge"), "ledger": silver.Table(src2, "merge", only_changed=True,
              snapshot_table="`<catalog>`.`snap`.`ledger`", position=...)}
    silver.run(session, tables, "`<catalog>`.`silver`", to, first=True)    # views created, merged tables built
    silver.run(session, tables, "`<catalog>`.`silver`", to)                # a round
"""
from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace

STATE = "_log_silver"
METHODS = ("shared", "view", "merge", "auto_cdc", "append")
# routing.py's silver names onto the methods here: merge_changed is merge with only_changed
FROM_ROUTE = {"shared": ("shared", False), "view": ("view", False), "merge_round": ("merge", False),
              "merge_changed": ("merge", True), "auto_cdc": ("auto_cdc", False), "append": ("append", False)}
SHARED = "_latest_merged_{group}"   # a group's table in the silver schema: its latest merged rows
OLD_SHARED = "_shared_"   # its name before (a schema built then): still found
# a group's table's comments, what Genie reads (the Stored silver page lists it with the tables)
SHARED_COMMENT = ("lfc_log_silver: the latest merged rows of a shared group of small silver tables (group 0, 1, ...): "
                  "one table for many, so a round is one MERGE for the whole group instead of one a table. It holds only "
                  "the rows changed since each table's snapshot: each changed key's latest row merged from the change "
                  "log (not the log itself, which keeps every change), or a delete marker. Not "
                  "for queries: each member table is a view of the same name in this schema, which reads its rows "
                  "here and takes the unchanged ones from its snapshot table. _log_silver's row for it says the "
                  "change-log position the group was brought up to.")
# each silver table's (or view's) comment, by its method, what Genie reads: given in the CREATE (a REPLACE drops one)
# and to one made before them at dashboard deploy (ensure_table_comments)
ABOUT = ("lfc_log_silver: one source table's current rows in silver, typed as the source's columns, named as the "
         "source table. Every cell gives the same rows; they differ in what is stored and what a round or a read "
         "costs. Its cell, and why, are its row in _flowthrough (route) and in routing_plan (cell, why). ")
TABLE_COMMENTS = {
    "shared": ABOUT + "Cell shared: a view over its group's table _latest_merged_<group> (each key changed since its "
                      "snapshot, latest row, deletes hidden) and its snapshot table (every other key); nothing of its "
                      "own stored, one MERGE a round for the whole group.",
    "view": ABOUT + "Cell view: a view over its snapshot table and the change log, nothing stored; each read finds "
                    "each key's last change itself (for a table rarely read).",
    "merge": ABOUT + "Cell merge_round or merge_changed: a Delta table of its own, built from its snapshot and the log, "
                     "then MERGEd with each round's changes (merge_changed: only in rounds that changed it). "
                     "_log_silver says the change-log position it is up to.",
    "append": ABOUT + "Cell append: a table without a key, kept without before images: its snapshot's rows and every "
                      "insert after it, appended each round (an update or a delete can't name its row: not applied).",
    "checkpoint": ("lfc_log_silver checkpoint: one silver table's rows as of a change-log position, copied from silver "
                   "(not the source), so a rebuild or a view starts here instead of from the first snapshot, and the "
                   "log up to that position can be trimmed. _log_silver.snapshot_table names the copy in use."),
}
SHARED_COMMENTS = {
    "destination": "The member table these rows belong to, as the change log names it (<prefix>.<schema>.<table>); "
                   "each member's view reads only its own destination.",
    "k": "The row's key as the change log carries it (its primary-key columns, or every column for a table without "
         "a key): with destination, one row per changed key.",
    "data": "The key's latest row as the change event carried it (a VARIANT with the source's columns); the member's "
            "view casts each column to the source's type.",
    "deleted": "true: the key was deleted at the source; the view hides it and its snapshot row. false or NULL: data "
               "is its current row.",
    "_seq": "The change-log position (v) and order at it (o) of the change data holds, kept only for a group whose "
            "events can land below its position (CdcLog.late): a round applies a change only when it is newer. NULL: "
            "not kept, the next change applies.",
}


@dataclass
class Table:
    src: object                          # an lfc_change_source source: columns, keys, changes_sql, current_sql
    method: str = "merge"                # one of METHODS
    only_changed: bool = False           # merge: skip a round with no event past the kept position
    # its snapshot read in place: a Delta table (a streaming table too) with the source's column names and types,
    # whatever took it (routing's snapshot_by: qbc's table, files converted with CONVERT TO DELTA or landed). None:
    # the snapshot is in the log. Views and MERGE read it in batch, AUTO CDC as a stream. A table group's (src a
    # GroupLog): {_source: its member's snapshot table}, read as one (a member without one: its log only)
    snapshot_table: str | dict | None = None
    position: object = None              # that snapshot's position (a Position, a group's member positions; None:
    #                                      before every change)
    group: str = ""                      # shared: its group (routing.Route.group)
    history: bool = False                # every version kept too, in <name>__history (history.SUFFIX)
    # the snapshot table's columns, lower case (aligned()): a column it lacks (added since) reads as the column's
    # default, else NULL. (): read as it is. A group's: {_source: its member's}
    snapshot_columns: tuple | dict = ()

    def __post_init__(self):
        # the version bound: a table is kept by its own MERGE only (its reads are by commit version; shared and history
        # read by sequence). Checked here, so every path that makes a Table (from_route, a rebuild) is refused alike.
        if getattr(self.src, "by_version", False) and (self.method not in ("merge", "shared") or self.history):
            raise ValueError(f"{getattr(self.src, 'table', '?')}: on the version bound a table is kept by its own MERGE or its "
                             f"group's (shared); the {self.method}{' with history' if self.history else ''} method isn't on "
                             "it yet")

    def current_sql(self, to=None) -> str:
        # silver's one rule: the snapshot table and the log's changes after it (up to `to`)
        from .combine import current_sql
        return current_sql(self.src, self.snapshot_sql, self.position, to)

    def snapshot_exprs(self, typed: bool = False) -> list | None:
        """Each column as the snapshot table gives it: its own (typed: cast to the source's type), or (one it lacks)
        its default, else NULL; untyped, None when it has every column (or its columns weren't read: aligned()). A
        collated key (CdcLog.collations) is cast either way: its snapshot column is a plain STRING."""
        have = set(self.snapshot_columns)
        coll = collated(self.src)
        if not typed and not coll and (not have or all(c.lower() in have for c in self.src.columns)):
            return None
        defaults = getattr(self.src, "defaults", {}) or {}
        return [(f"CAST({_q(c)} AS {ty}) AS {_q(c)}" if typed or c in coll else _q(c)) if not have or c.lower() in have else
                f"CAST({defaults.get(c) or 'NULL'} AS {ty}) AS {_q(c)}" for c, ty in self.src.columns.items()]

    def _member_snapshot(self, source, table: str) -> str:
        """Members' snapshot rows in one snapshot table, each with its _source, each column as the group's (one it
        lacks: its default). source: one member, or several sharing the table (a shared snapshot, the group's
        checkpoint), read once. A shared table (several members name it, or it has a _source column: a source
        table never has one, the group reserves the name) holds every one's rows: theirs taken by _source."""
        from lfc_change_source.group_log import SOURCE
        sources = [source] if isinstance(source, str) else sorted(source)
        have = set((self.snapshot_columns or {}).get(sources[0], ()))   # one table: the same columns for each
        defaults = getattr(self.src, "defaults", {}) or {}
        coll = collated(self.src)
        cols = [f"{_lit(sources[0])} AS {_q(SOURCE)}" if len(sources) == 1 else _q(SOURCE)] + [
            (f"CAST({_q(c)} AS {ty}) AS {_q(c)}" if c in coll else _q(c)) if not have or c.lower() in have else
            f"CAST({defaults.get(c) or 'NULL'} AS {ty}) AS {_q(c)}"
            for c, ty in self.src.columns.items() if c != SOURCE]
        if SOURCE not in have and list((self.snapshot_table or {}).values()).count(table) == 1:   # its own table
            return f"SELECT {', '.join(cols)} FROM {table}"
        where = f"= {_lit(sources[0])}" if len(sources) == 1 else f"IN ({', '.join(_lit(x) for x in sources)})"
        return f"SELECT {', '.join(cols)} FROM {table} WHERE {_q(SOURCE)} {where}"

    @property
    def snapshot_sql(self) -> str | None:
        if not self.snapshot_table:
            return None
        if isinstance(self.snapshot_table, dict):   # a table group's: every member's snapshot as one
            by: dict = {}   # {snapshot table: its members}: a table several share read once
            for m, x in self.snapshot_table.items():
                if x:
                    by.setdefault(x, []).append(m)
            return " UNION ALL ".join(self._member_snapshot(ms, x) for x, ms in by.items())
        cols = self.snapshot_exprs()
        return f"SELECT {'*' if cols is None else ', '.join(cols)} FROM {self.snapshot_table}"

    @property
    def snapshot_from(self) -> str | None:
        """What a FROM reads the snapshot as: its table, or snapshot_sql's projection when it lacks a column."""
        sql = self.snapshot_sql
        if sql is None:
            return None
        return self.snapshot_table if isinstance(self.snapshot_table, str) and sql.startswith("SELECT * ") else f"({sql})"


def _name_parts(name: str) -> list:
    """catalog, schema, table of a qualified name, each unquoted (backticks, a doubled one inside)."""
    import re
    parts = re.findall(r"`((?:[^`]|``)*)`|([^.`]+)", name)
    return [(a or b).replace("``", "`") for a, b in parts]


def aligned(session, tables: dict) -> dict:
    """The tables with their snapshot table's columns read (one information_schema query a catalog, for every snapshot
    schema's tables: a table group's members each have one), for a build from the snapshot after the source's columns
    changed: a column the snapshot lacks is its default (snapshot_sql). A snapshot table that isn't there has no
    columns read (None: as built)."""
    def snaps(t) -> list:   # a table's snapshot tables: one, or a group's members'
        return [x for x in (t.snapshot_table.values() if isinstance(t.snapshot_table, dict) else [t.snapshot_table])
                if x]
    by: dict = {}   # {catalog: {(schema, table)}}
    for t in tables.values():
        for x in snaps(t):
            p = _name_parts(x)
            if len(p) == 3:
                by.setdefault(p[0], set()).add((p[1], p[2].lower()))
    seen: dict = {}
    for cat, pairs in by.items():
        schemas = sorted({a for a, _ in pairs})
        names = sorted({b for _, b in pairs})
        rows = session.sql(f"SELECT table_schema, lower(table_name), lower(column_name) FROM "
                           f"{_q(cat)}.information_schema.columns WHERE table_schema IN "
                           f"({', '.join(_lit(x) for x in schemas)}) AND lower(table_name) IN "
                           f"({', '.join(_lit(x) for x in names)}) ORDER BY table_schema, table_name, ordinal_position"
                           ).collect()
        for r in rows:
            if (r[0], r[1]) in pairs:
                seen.setdefault((cat, r[0], r[1]), []).append(r[2])
    def cols_of(x):
        p = _name_parts(x) if x else []
        return seen.get((p[0], p[1], p[2].lower())) if len(p) == 3 else None
    out = {}
    for n, t in tables.items():
        if isinstance(t.snapshot_table, dict):
            got = {m: tuple(c) for m, x in t.snapshot_table.items() if (c := cols_of(x))}
            out[n] = replace(t, snapshot_columns=got) if got else t
            continue
        cols = cols_of(t.snapshot_table)
        out[n] = replace(t, snapshot_columns=tuple(cols)) if cols else t
    return out


def keyed(src):
    """The source as silver keys it: a keyless one whose log carries before images keyed by its whole row
    (lfc_change_source.by_row), else as it is. Every path that makes a Table from a source calls this first."""
    from lfc_change_source.by_row import keyed as by_row
    return by_row(src)


def method_of(src, silver_name: str) -> tuple:
    """(method, only_changed) for a route's silver name and a keyed() source (the one place that decides it): a
    keyless table without before images is always append, its inserts appended; one keyed by its whole row takes its
    route, but MERGE for shared or AUTO CDC (a group matches the landing's stored key, the pipeline the event's), as
    for a collated key (CdcLog.collations: both match the key's text byte for byte)."""
    if not src.keys:
        return "append", False
    method, only = FROM_ROUTE[silver_name]
    if method in ("shared", "auto_cdc") and collated(src):
        return "merge", only
    if method in ("shared", "auto_cdc") and getattr(src, "whole_row", False):   # a slow table's route: skip idle rounds
        return "merge", True
    if method == "shared" and not getattr(src, "shareable", True):   # a moved table reads two logs; a group scans one
        return "merge", False
    return method, only


def collated(src) -> set:
    """A source's collated key columns (CdcLog.collations)."""
    return set(getattr(src, "collations", None) or {})


def from_route(src, route, snapshot_table=None, position=None) -> Table:
    """A Table from a routing.Route and a source (keyed() here): its silver name as a method here (shared: in its
    route's group). A moved table (two logs) routed shared is kept by MERGE instead (method_of, the same on every
    path); flowthrough doesn't build moved tables (lfc_log_silver.planned does)."""
    src = keyed(src)
    method, only = method_of(src, route.silver)
    return Table(src, method, only, snapshot_table, position, getattr(route, "group", "") or "",
                 bool(getattr(route, "history", False)) and has_history(src))


def has_history(src) -> bool:
    """Whether a source's table can keep its versions (history.py): a key that isn't its whole row."""
    return bool(src.keys) and not getattr(src, "whole_row", False)


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


CLUSTER_MAX = 4   # Delta liquid clustering takes at most 4 columns
# The merge, history and shared tables clustered by their key (a shared table by destination, then k) when built:
# a MERGE then reads only the files holding the keys it touches. Off: a round touching every source touches every
# file either way, and the build sorts (TPC-E synth: no file skipped, the round no faster). Set by the
# caller (zerobus_debezium --silver-cluster).
CLUSTER = False
# How a MERGE matches a target row's key to a change's: <=> (NULL matches NULL: a key column may hold NULL) or =
# (key columns never NULL, as a source's primary key: a plain equality the warehouse may skip files by). Set by the
# caller (zerobus_debezium --silver-key-equal).
KEY_EQ = "<=>"
# A history MERGE's touched keys named as literals on the target, up to this many (0: off): history.key_filters
# reads them first; past it (most files touched either way) or with a NULL key, no filter. Set by the caller
# (zerobus_debezium --silver-key-filter).
KEY_FILTER = 0


def cluster_by(keys) -> str:
    """A table's CLUSTER BY clause on its key (its first CLUSTER_MAX columns) when CLUSTER; "" when not, or for a
    keyless table."""
    return f"CLUSTER BY ({', '.join(_q(k) for k in list(keys)[:CLUSTER_MAX])}) " if CLUSTER and keys else ""


def _lit(text: str) -> str:
    return "'" + str(text).replace("'", "''") + "'"


def _target(schema: str, name: str) -> str:
    return f"{schema}.{_q(name)}"


# _log_silver's columns and comments, what the dashboard's "Stored silver tables" shows and Genie reads
STATE_COLUMNS = (("target", "STRING"), ("kind", "STRING"), ("position", "STRING"), ("last_write_rows", "BIGINT"),
                 ("last_write_seconds", "DOUBLE"), ("updated_at", "TIMESTAMP"), ("snapshot_table", "STRING"))
STATE_RENAMED = {"rows": "last_write_rows", "seconds": "last_write_seconds"}   # a state table from before: renamed
STATE_COMMENT = ("lfc_log_silver: one row per silver table in this schema (or a shared group's table _latest_merged_<group>), "
                 "upserted by target each time a statement writes the table: the change-log position it was brought up "
                 "to, the snapshot table it was built from, and the rows and seconds of that last write. Empty until the first "
                 "silver round writes a table.")
STATE_COMMENTS = {
    "target": "The silver table (a table or a view in this schema), or a shared group's table _latest_merged_<group> that "
              "holds the changes of several small tables.",
    "kind": "The kind of position in position, the source's own order of its changes: lsn (PostgreSQL), binlog "
            "(MySQL), scn or scn_rs (Oracle), change_lsn (SQL Server), db2_lsn, ifx_lsn, hlc (CockroachDB), ts_ns, "
            "gateway_cursor (a Lakeflow Connect gateway). observe: a view made while the plan is observed (position "
            "empty).",
    "position": "The change-log position the table was brought up to: every change event at or before it is in the "
                "table, and the next round applies only the events after it. A number as text (hlc, gateway_cursor "
                "and scn_rs compare as text). Empty for kind observe.",
    "last_write_rows": "Rows the warehouse reported (num_affected_rows) for the one statement that last wrote this "
                       "table: a MERGE's rows inserted, updated or deleted; an append's rows inserted. 0 for a view, a "
                       "build (CREATE OR REPLACE TABLE), a checkpoint copy, or when the statement returned no count. "
                       "A shared group's build: its number of member tables. A shared table is a view (0 here, nothing "
                       "written to it): its changes are written to its group's _latest_merged_<group> table, whose "
                       "row counts every member's rows together (the FlowThrough dashboard leaves a view's cell empty).",
    "last_write_seconds": "How long it took to materialize into this silver table what had already landed: the change "
                          "log's events up to position, over its snapshot table. Wall-clock seconds of the one statement "
                          "that last wrote it, timed by the caller from submit to result (includes the warehouse's queue "
                          "and start time). Not measured here: the time from the source to the change log, or from the "
                          "source to the snapshot (the dashboard's Newest change age shows the log's), nor the wait for "
                          "the next round; not the whole round's time. 0.0 for a checkpoint copy.",
    "updated_at": "When this row was last written (the save after that statement).",
    "snapshot_table": "The snapshot table (catalog.schema.table) the silver table was built from or reads, with the "
                      "change log's events after its position applied over it. NULL: none (its rows come from the "
                      "change log alone), and for a shared group's row.",
}


def ensure_state(session, schema: str) -> None:
    """The state table made, or one from before brought up to date (positions kept): the snapshot_table column added,
    rows and seconds renamed (STATE_RENAMED, after column mapping by name, which a rename needs), and the comments
    (STATE_COMMENTS) given; one DESCRIBE, and a statement only for what is missing."""
    from lfc_change_source import comments
    t = f"{schema}.{STATE}"
    session.sql(f"CREATE TABLE IF NOT EXISTS {t} ({comments.columns_sql(STATE_COLUMNS, STATE_COMMENTS)}) "
                f"COMMENT '{comments.sq(STATE_COMMENT)}'")
    try:
        have = comments.describe(session, t)
    except Exception:  # noqa: BLE001  a session that can't describe it: the CREATE above has the columns
        return
    if not have or not have["columns"]:
        return
    cols = {c.lower() for c in have["columns"]}
    if "snapshot_table" not in cols:   # a state table from before the snapshot_table column
        session.sql(f"ALTER TABLE {t} ADD COLUMNS (snapshot_table STRING)").collect()
    old = {o: n for o, n in STATE_RENAMED.items() if o in cols and n not in cols}
    if old:
        session.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')").collect()
        for o, n in old.items():
            session.sql(f"ALTER TABLE {t} RENAME COLUMN `{o}` TO `{n}`").collect()
    if "snapshot_table" not in cols or old:
        have = comments.describe(session, t) or have
    comments.ensure(session, t, STATE_COMMENTS, STATE_COMMENT, have=have)


def read_state_rows(session, q: str, ensure, missing=("TABLE_OR_VIEW_NOT_FOUND",), reread: bool = True) -> list:
    """q's rows. A state table that is missing (an error naming one of missing: no table, or a column of one from
    before) is made by ensure() first, and q read again (reread), or [] when a table just made is known to be empty
    (no CREATE or DESCRIBE a round). Spark's AnalysisException and the warehouse's RuntimeError both come as text."""
    try:
        return session.sql(q).collect()
    except Exception as e:
        if not any(m in str(e) for m in missing):
            raise
        ensure()
        return session.sql(q).collect() if reread else []


def state(session, schema: str) -> dict:
    """{target: (kind, position, snapshot table)} kept for each silver table, in one read; a state table that is
    missing, or from before the snapshot_table column, made first (read_state_rows)."""
    q = f"SELECT target, kind, position, snapshot_table FROM {schema}.{STATE}"
    rows = read_state_rows(session, q, lambda: ensure_state(session, schema),
                           missing=("TABLE_OR_VIEW_NOT_FOUND", "UNRESOLVED_COLUMN"))
    return {r[0]: (r[1], r[2], r[3] if len(r) > 3 else None) for r in rows}


def positions(session, schema: str, st: dict | None = None) -> dict:
    """{target: (kind, position)} kept for each silver table (st: state() read already, else read now)."""
    return {k: (v[0], v[1]) for k, v in (st if st is not None else state(session, schema)).items()}


def snapshots(session, schema: str, st: dict | None = None) -> dict:
    """{target: the snapshot table it was built from} (None: none, its snapshot was in the log; st: state())."""
    return {k: v[2] for k, v in (st if st is not None else state(session, schema)).items()}




def snapshot_text(snapshot_table) -> str | None:
    """A Table's snapshot_table as _log_silver keeps it: its name, or a group's {_source: name} as one JSON object."""
    import json
    if isinstance(snapshot_table, dict):
        return json.dumps(snapshot_table, sort_keys=True)
    return snapshot_table


def _at(to) -> tuple:
    """(kind, text) _log_silver keeps a position as: a Position's, or a group's member positions as one JSON object."""
    from lfc_change_source.group_log import kind_of, position_text
    return kind_of(to), position_text(to)


def _after(kept: dict, name: str, to):
    """The position kept for `name` (positions()), as a round reads after it: a Position, a group's member positions,
    None when none is kept (to: the round's, for the kind)."""
    from lfc_change_source.group_log import kind_of, position_from
    kind, pos = kept.get(name, (kind_of(to), None))
    return position_from(kind, pos)


def _save(session, schema: str, rows: list) -> None:
    """[(target, kind, position, rows, seconds, snapshot table or None)] into the state, one MERGE for the run (a state
    table with the columns' old names: brought up to date by ensure_state, then the MERGE again)."""
    if not rows:
        return
    snap = lambda r: _lit(snapshot_text(r[5])) if len(r) > 5 and r[5] else "CAST(NULL AS STRING)"
    vals = ", ".join(f"({_lit(r[0])}, {_lit(r[1])}, {_lit(r[2])}, {int(r[3] or 0)}, {r[4]:.3f}, {snap(r)})" for r in rows)
    q = (f"MERGE INTO {schema}.{STATE} s USING (SELECT * FROM VALUES {vals} AS n(target, kind, position, "
         "last_write_rows, last_write_seconds, snapshot_table)) n ON s.target = n.target WHEN MATCHED THEN UPDATE SET "
         "s.kind = n.kind, s.position = n.position, s.last_write_rows = n.last_write_rows, s.last_write_seconds = "
         "n.last_write_seconds, s.updated_at = current_timestamp(), s.snapshot_table = n.snapshot_table WHEN NOT "
         "MATCHED THEN INSERT (target, kind, position, last_write_rows, last_write_seconds, updated_at, snapshot_table) "
         "VALUES (n.target, n.kind, n.position, n.last_write_rows, n.last_write_seconds, current_timestamp(), "
         "n.snapshot_table)")
    try:
        session.sql(q)
    except Exception as e:   # Spark's AnalysisException or the warehouse's RuntimeError
        if "last_write_" not in str(e) and "snapshot_table" not in str(e):
            raise
        ensure_state(session, schema)
        session.sql(q)


def _advance(session, schema: str, names: list, to) -> None:
    """The quiet targets' kept positions moved to `to` (idle() read their range and found no event in it), so the
    next round reads them, and the log slice holds them, from here, not from their last write; their last write's
    rows, seconds and time stay as they were. One UPDATE for the round."""
    if not names:
        return
    kind, pos = _at(to)
    session.sql(f"UPDATE {schema}.{STATE} SET kind = {_lit(kind)}, position = {_lit(pos)} WHERE target IN "
                f"({', '.join(_lit(n) for n in sorted(names))})")


def view_sql(t: Table, target: str) -> str:
    cols = ", ".join(_q(c) for c in t.src.columns)
    return f"CREATE OR REPLACE VIEW {target} COMMENT {_lit(TABLE_COMMENTS['view'])} AS SELECT {cols} FROM ({t.current_sql()})"


def build_sql(t: Table, target: str, to=None) -> str:
    """A merge table built from its current rows up to `to` (the position it is then kept at: a change after it is
    the next round's)."""
    cols = ", ".join(_q(c) for c in t.src.columns)
    return (f"CREATE OR REPLACE TABLE {target} {cluster_by(t.src.keys)}COMMENT {_lit(TABLE_COMMENTS['merge'])} AS "
            f"SELECT {cols} FROM "
            f"({t.current_sql(to)})")


def _typed_snapshot(t: Table) -> str:
    return ", ".join(f"CAST({_q(c)} AS {ty}) AS {_q(c)}" for c, ty in t.src.columns.items())


def append_build_sql(t: Table, target: str, to) -> str:
    """A keyless table: its snapshot's rows and every insert after the snapshot's position up to `to` (an update or
    delete can't name a row). An event replayed counts once; two events of the same row at one position count twice."""
    cols = ", ".join(_q(c) for c in t.src.columns)
    ins = f"SELECT DISTINCT {cols}, _seq, _event FROM ({t.src.inserts_sql(t.position, to)})"
    snap = f"SELECT {_typed_snapshot(t)} FROM {t.snapshot_from} UNION ALL " if t.snapshot_table else ""
    return f"CREATE OR REPLACE TABLE {target} COMMENT {_lit(TABLE_COMMENTS['append'])} AS {snap}SELECT {cols} FROM ({ins})"


def append_sql(t: Table, target: str, after, to) -> str:
    """A round of a keyless table: the inserts after its kept position up to `to`, appended."""
    cols = ", ".join(_q(c) for c in t.src.columns)
    return (f"INSERT INTO {target} ({cols}) SELECT {cols} FROM (SELECT DISTINCT {cols}, _seq, _event FROM "
            f"({t.src.inserts_sql(after, to)}))")


def appended(session, tables: dict, schema: str, to, threads: int = 16, first: bool = False) -> dict:
    """Each keyless table built (first) or its new inserts appended from its kept position, kept at `to`."""
    from lfc_change_source.contract import Position
    ensure_state(session, schema)
    kept = positions(session, schema)

    def after(n):
        kind, pos = kept.get(n, (to.kind, None))
        return Position(kind, pos) if pos is not None else None
    stmts = {n: (append_build_sql(t, _target(schema, n), to) if first or n not in kept or
                 renewed({n: t}, snapshots(session, schema)) else append_sql(t, _target(schema, n), after(n), to))
             for n, t in tables.items()}
    done = _each(session, stmts, threads)
    _save(session, schema, [(n, *_at(to), r, s, tables[n].snapshot_table) for n, (r, s) in done.items()])
    return done


def patch_sql(t: Table, target: str, patch_table: str, keys_table: str, at, to) -> str:
    """A patch into a MERGE table (lfc_change_source.patch: some keys' rows read again from the source after `at`):
    for each key in keys_table, its patch row at `at` or its last change after it up to `to` (combine.last_sql,
    silver's rule with the patch as the snapshot); a key with neither, or whose last is a delete, is deleted (a
    collated key set to its newer text). Other
    keys untouched; the table's kept position stays `to`. Only a MERGE table: a view reads its snapshot, a group its
    stored keys (take a new snapshot there)."""
    from lfc_change_source.contract import DELETE, OP

    from .combine import last_sql
    if t.method != "merge":
        raise ValueError(f"{t.src.destination}: a patch goes into a MERGE table, not {t.method} (take a new snapshot)")
    src = t.src
    keys = list(src.keys)
    typed = ", ".join(f"CAST({_q(k)} AS {src.columns[k]}) AS {_q(k)}" for k in keys)
    on_k = " AND ".join(f"k.{_q(k)} <=> l.{_q(k)}" for k in keys)
    last = (f"SELECT l.* FROM ({last_sql(src, f'SELECT * FROM {patch_table}', at, to)}) l "
            f"WHERE EXISTS (SELECT 1 FROM (SELECT {typed} FROM {keys_table}) k WHERE {on_k})")
    rest = [c for c in src.columns if c not in keys]
    # a key's text from its patch row or last change (a collated key: the source's newer text), else the key list's
    c = (f"SELECT {', '.join(f'coalesce(l.{_q(x)}, k.{_q(x)}) AS {_q(x)}' for x in keys)}"
         + "".join(f", l.{_q(x)}" for x in rest)
         + f", l.{OP} IS NULL OR l.{OP} = '{DELETE}' AS __gone "
         f"FROM (SELECT DISTINCT {typed} FROM {keys_table}) k LEFT JOIN ({last}) l ON {on_k}")
    on = " AND ".join(f"t.{_q(k)} {KEY_EQ} c.{_q(k)}" for k in keys)
    coll = collated(src)   # a collated key takes the source's newer text, as merge_sql sets it
    sets = ", ".join(f"t.{_q(x)} = c.{_q(x)}" for x in src.columns if x not in keys or x in coll)
    names = ", ".join(_q(x) for x in src.columns)
    vals = ", ".join(f"c.{_q(x)}" for x in src.columns)
    return (f"MERGE INTO {target} t USING ({c}) c ON {on} WHEN MATCHED AND c.__gone THEN DELETE "
            + (f"WHEN MATCHED THEN UPDATE SET {sets} " if sets else "")
            + f"WHEN NOT MATCHED AND NOT c.__gone THEN INSERT ({names}) VALUES ({vals})")


def patch(session, t: Table, schema: str, name: str, patch_table: str, keys_table: str, at) -> dict:
    """A patch applied to silver table name in schema (patch_sql), up to the table's kept position: {"rows",
    "seconds"} as a round's statement gives them. Its kept position is unchanged; the next round goes on from it."""
    from lfc_change_source.contract import Position
    kept = positions(session, schema).get(name)
    if not kept or kept[1] is None:
        raise ValueError(f"{name}: no kept position in {schema}: build it first (a patch goes into a built table)")
    rows, seconds = _each(session, {name: patch_sql(t, _target(schema, name), patch_table, keys_table, at,
                                                    Position(kept[0], kept[1]))}, 1)[name]
    return {"rows": rows, "seconds": seconds}


def merge_sql(src, target: str, after, to, changes: str | None = None) -> str:
    """Each key's last change after `after` up to `to` into the silver table: deletes, then updates and inserts
    (changes: the keys' last changes already chosen, late_merge_sql's). A collated key is set too: 'ABC' onto the
    row 'abc' matches it, and the row takes the source's newer text."""
    from lfc_change_source.contract import DELETE, OP, last_change_sql
    cols = list(src.columns)
    on = " AND ".join(f"t.{_q(k)} {KEY_EQ} c.{_q(k)}" for k in src.keys)
    coll = collated(src)
    sets = ", ".join(f"t.{_q(c)} = c.{_q(c)}" for c in cols if c not in src.keys or c in coll)
    names = ", ".join(_q(c) for c in cols)
    vals = ", ".join(f"c.{_q(c)}" for c in cols)
    changes = changes or last_change_sql(src.changes_sql(after, to), src.keys)
    return (f"MERGE INTO {target} t USING ({changes}) c ON {on} "
            f"WHEN MATCHED AND c.{OP} = '{DELETE}' THEN DELETE "
            + (f"WHEN MATCHED THEN UPDATE SET {sets} " if sets else "")
            + f"WHEN NOT MATCHED AND c.{OP} <> '{DELETE}' THEN INSERT ({names}) VALUES ({vals})")


SEEN = "__seen"   # a late table's side table: <table>__seen, each key changed within its lookback and its newest _seq


def seen_target(target: str) -> str:
    """A late table's side table, next to it: `<schema>`.`<table>__seen`."""
    return target[:-1] + SEEN + "`"


def late_of(src) -> int:
    """How far below a round's position its events can still land (CdcLog.late); 0 for a source that doesn't say,
    or one silver doesn't key. On the version bound (by_version) a round reads one commit version back: that version's
    events are already in the side table at their seq, so the re-read applies nothing (the side table keeps every key's
    newest seq on the version bound: late_merge_sql drops none by version)."""
    if not keyed(src).keys:
        return 0
    return 1 if getattr(src, "by_version", False) else int(getattr(src, "late", 0) or 0)


def lookback(src, at, floor=None):
    """The position `late` below `at` (None: None), never below floor (a snapshot's position: its events are in the
    snapshot already). Member positions (a table group's), or floors by member: each member's own."""
    from lfc_change_source.contract import Position
    if at is None:
        return None
    if isinstance(at, dict) or isinstance(floor, dict):
        ms = list(at) if isinstance(at, dict) else list(floor)
        return {m: lookback(src, at.get(m) if isinstance(at, dict) else at,
                            floor.get(m) if isinstance(floor, dict) else floor) for m in ms}
    lo = int(at.value) - late_of(src)
    if floor is not None and floor.kind == at.kind:
        lo = max(lo, int(floor.value))
    return Position(at.kind, str(lo))


def _least(p) -> int | None:
    """A number position's value, or the least of member positions' (None: none, or a member without one): a side
    table's entries at or below it are past every member's lookback."""
    ps = list(p.values()) if isinstance(p, dict) else [p]
    return None if not ps or any(q is None for q in ps) else min(int(q.value) for q in ps)


def _seen_cols(src) -> tuple:
    from lfc_change_source.contract import SEQ
    keys = [_q(k) for k in keyed(src).keys]
    return keys, ", ".join(keys + [SEQ])


def late_build_sql(t: Table, target: str, to=None) -> list:
    """A late table's build: build_sql, then its side table, empty (seeded from a second read of the log, an event
    landing between the two reads would count as applied and never be): the first round after it applies the
    lookback's newest changes once."""
    src = keyed(t.src)
    _, cols = _seen_cols(src)
    if getattr(src, "by_version", False) and t.snapshot_table:
        raise ValueError(f"{getattr(src, 'table', '?')}: a snapshot isn't on the version bound yet (its sequence can't bound "
                         "the version reads)")
    if getattr(src, "by_version", False) and to is not None:   # seeded with each key's newest seq the build applied
        seen = f"CREATE OR REPLACE TABLE {seen_target(target)} AS SELECT {cols} FROM ({_late_changes(src, None, to)})"
    else:
        seen = f"CREATE OR REPLACE TABLE {seen_target(target)} AS SELECT {cols} FROM ({_schema_changes(src)}) WHERE false"
    return [build_sql(t, target, to), seen]


def late_target(target: str) -> str:
    """A late table's round's changes, read once a round: `<schema>`.`<table>__late`."""
    return target[:-1] + "__late`"


def _schema_changes(src) -> str:
    """A source's changes with no row (a side table's columns only): on the version bound an empty window, which reads
    no feed (a log's own rows, none); else the changes from the start, which is never run."""
    from lfc_change_source.contract import Position
    if getattr(src, "by_version", False):
        empty = Position("log_version", "0")
        return _late_changes(src, empty, empty)
    return _late_changes(src, None, None)


def _late_changes(src, lo, to) -> str:
    from lfc_change_source.contract import last_change_sql
    return last_change_sql(src.changes_sql(lo, to), src.keys)


class Steps(list):
    """A table's statements run in order whose affected rows are statement `counted`'s (default: the last one)."""

    def __init__(self, steps, counted: int = -1):
        super().__init__(steps)
        self.counted = counted


def late_merge_sql(src, target: str, after, to, floor=None) -> list:
    """A late table's round over the events after the lookback below `after` up to `to`, the log read once: its
    side table made if missing (a table built before late was set: empty, so the round applies the lookback's newest
    once); each key's last change staged in <table>__late (both MERGEs read it, so an event landing meanwhile is
    neither applied nor seen until a later round); merge_sql's MERGE of a staged change only when it is newer than
    the key's seen one (or the key has none: its applied change is below the lookback), so an older event landing
    late, after a delete too, is never applied, a later one landing below `after` is, and one applied already isn't
    again; then the side table kept to each key's newest (an entry at or below the next round's lookback dropped: no
    event that old is read again). Its rows: the MERGE's."""
    from lfc_change_source.contract import SEQ
    src = keyed(src)
    keys, cols = _seen_cols(src)
    on = " AND ".join(f"s.{k} <=> c.{k}" for k in keys)
    if getattr(src, "by_version", False) and floor is not None and getattr(floor, "kind", None) != "log_version":
        # a snapshot's (sequence) floor: not on the version bound
        raise ValueError(f"{getattr(src, 'table', '?')}: a snapshot's floor isn't on the version bound yet (its sequence "
                         "can't be compared with a commit version)")
    lo = lookback(src, after, floor)
    gone = lookback(src, to, floor)
    least = _least(gone)
    # the side table keeps every key's newest seq on the version bound (its values are commit versions, not positions:
    # nothing is dropped by them); on a position it drops the keys at or below the next round's lookback
    if getattr(src, "by_version", False):
        least = None
    drop = (f" WHEN NOT MATCHED BY SOURCE AND s.{SEQ}.v <= {least} THEN DELETE" if least is not None else "")
    made = (f"CREATE TABLE IF NOT EXISTS {seen_target(target)} AS SELECT {cols} FROM "
            f"({_schema_changes(src)}) WHERE false")
    stage = f"CREATE OR REPLACE TABLE {late_target(target)} AS {_late_changes(src, lo, to)}"
    c = f"SELECT * FROM {late_target(target)}"
    new = (f"SELECT c.* FROM ({c}) c LEFT JOIN {seen_target(target)} s ON {on} "   # a seen _seq is never NULL
           f"WHERE s.{SEQ} IS NULL OR c.{SEQ} > s.{SEQ}")
    seen = (f"MERGE INTO {seen_target(target)} s USING ({c}) c ON {on} WHEN MATCHED AND c.{SEQ} > s.{SEQ} THEN UPDATE "
            f"SET s.{SEQ} = c.{SEQ} WHEN NOT MATCHED THEN INSERT ({cols}) VALUES "
            f"({', '.join('c.' + x for x in cols.split(', '))}){drop}")
    return Steps([made, stage, merge_sql(src, target, lo, to, changes=new), seen], counted=2)


def _each(session, statements: dict, threads: int, failed: list | None = None) -> dict:
    """{name: statement} run `threads` at once: {name: (affected rows or None, seconds)}; a statement may be a list,
    run in order (its last one's rows, or a Steps' counted one's). failed: a statement that raises is left out and its (name, error) added there,
    the others still run; else the first error raises."""
    def run(sql):
        out = [session.sql(q).collect() for q in ([sql] if isinstance(sql, str) else sql)]
        return out[getattr(sql, "counted", -1)] if out else None

    def one(item):
        name, sql = item
        t0 = time.time()
        if failed is not None:
            try:
                r = run(sql)
            except Exception as e:   # noqa: BLE001  the caller saves what completed, then raises it
                failed.append((name, e))
                return name, None
        else:
            r = run(sql)
        n = None
        try:
            n = int(r[0].asDict().get("num_affected_rows")) if r else 0
        except Exception:  # noqa: BLE001  a statement or session that returns no counts
            pass
        return name, (n, time.time() - t0)
    from lfc_change_source import tracing
    # the statements: one span for all, never a span each
    with tracing.batch("statements", count=len(statements)), ThreadPoolExecutor(threads) as pool:
        return {n: r for n, r in pool.map(tracing.child(one), statements.items()) if r is not None}


def views(session, tables: dict, schema: str, threads: int = 16, to=None) -> dict:
    """A view per table over its current rows, its snapshot table recorded (a different one later: recreated).
    {name: (None, seconds)}."""
    done = _each(session, {n: view_sql(t, _target(schema, n)) for n, t in tables.items()}, threads)
    if to is not None and done:
        ensure_state(session, schema)
        _save(session, schema, [(n, *_at(to), 0, sec, tables[n].snapshot_table) for n, (_, sec) in done.items()])
    return done



def build(session, tables: dict, schema: str, to, threads: int = 16) -> dict:
    """Each table built from its current rows, kept at `to` (read before the builds: a change after it is applied
    again by the next apply, the same result for SCD type 1). {name: (None, seconds)}."""
    ensure_state(session, schema)
    tables = aligned(session, tables)
    done = _each(session, {n: (late_build_sql if late_of(t.src) else build_sql)(t, _target(schema, n), to)
                           for n, t in tables.items()}, threads)
    _save(session, schema, [(n, *_at(to), 0, s, tables[n].snapshot_table) for n, (_, s) in done.items()])
    return done


def _norm_type(t: str) -> str:
    return "".join(str(t).lower().split()).replace("integer", "int")


def silver_columns(session, schema: str) -> dict:
    """{table: {column: type}} of every table and view in the silver schema (objects(), one query)."""
    return {n: o["columns"] for n, o in objects(session, schema).items()}


def objects(session, schema: str) -> dict:
    """{name (lower-case): {"kind": "VIEW" | "TABLE", "columns": {column: type}}} of every table and view in the
    silver schema, one information_schema query: what schema_changed and method_changed compare, and whether the
    state tables are there."""
    cat, sch = [x.strip("`").replace("``", "`") for x in schema.split("`.`")]
    rows = session.sql(f"SELECT c.table_name, c.column_name, c.full_data_type, t.table_type FROM "
                       f"{_q(cat)}.information_schema.columns c JOIN {_q(cat)}.information_schema.tables t ON "
                       f"t.table_schema = c.table_schema AND t.table_name = c.table_name WHERE c.table_schema = "
                       f"{_lit(sch)}").collect()
    out: dict = {}
    for r in rows:
        o = out.setdefault(r[0].lower(), {"kind": "VIEW" if r[3] == "VIEW" else "TABLE", "columns": {}})
        o["columns"][r[1].lower()] = _norm_type(r[2])
    return out


def schema_changed(session, tables: dict, schema: str, objs: dict | None = None) -> list:
    """The silver tables whose columns (names or types) differ from their source's now (a table not built yet left
    out): its view is recreated, its MERGE table rebuilt from the log. objs: objects() read already."""
    have = {n: o["columns"] for n, o in objs.items()} if objs is not None else silver_columns(session, schema)
    out = []
    for n, t in tables.items():
        cur = have.get(n.lower())
        own = getattr(t.src, "own_view", False)   # a per-member table's view has the member's columns: no _source
        want = {c.lower(): _norm_type(ty) for c, ty in t.src.columns.items() if not (own and c == "_source")}
        if cur is not None and cur != want:
            out.append(n)
    return out


def renewed(tables: dict, kept_snap: dict) -> list:
    """The tables kept from a snapshot table other than the one they have now (a new snapshot is a new table; a
    table built before its snapshot was ready, from the log alone, counts too): rebuilt, or its view recreated."""
    return [n for n, t in tables.items() if n in kept_snap and kept_snap[n] != snapshot_text(t.snapshot_table)]



def changed(session, tables: dict, schema: str, to, kept: dict | None = None) -> list:
    """The tables with a change event after their kept position, up to `to` (idle(): a table never built, or a table
    group's member without a position, counts as changed)."""
    kept = kept if kept is not None else positions(session, schema)
    quiet = idle(session, {n: [t.src] for n, t in tables.items()}, to, kept)
    return [n for n in tables if n not in quiet]


def _read_from(srcs: list, after, to) -> list | None:
    """idle()'s reads for one target: [(log, destination, member, position)], or None when it can't be idle (no kept
    position, a member without one, a moved table kept at or before its cut: its old log isn't read; a table with
    foreign key actions: its parents' deletes change it too; a late source: its events can land below the position).
    A moved table or its actions are found through a
    wrapper (by_row, fk), which passes their attributes on."""
    from lfc_change_source.group_log import member_at
    from lfc_change_source.moved import _le
    if after is None:
        return None
    out = []
    for s in srcs:
        if getattr(s, "edges", None):
            return None
        if late_of(s):   # its events can land below its position: never quiet, so never moved past one (CdcLog.late)
            return None
        cut = getattr(s, "cut", None)
        if cut is not None and (isinstance(after, dict) or _le(after, cut)):
            return None
        for d, m in _member_dests(s):
            if m is None and (isinstance(after, dict) or isinstance(to, dict)):
                return None
            p = after if m is None else member_at(after, m)
            if p is None:
                return None
            out.append(((s.fq, s.seq), d, m, p, s))
    return out


def idle(session, targets: dict, to, kept: dict) -> set:
    """The targets with no change event after their kept position up to `to`: a round leaves them as they are (their
    MERGE would change nothing) and their positions where they were (docs/design-n1-silver.md S7). targets: {name:
    [sources]}, a table's source or a shared cell's members'; kept: positions(). One grouped query a log (two when
    it has both table groups and single tables): its destinations' newest events, a table group's from each member's
    earliest kept position up to its own `to`, then each target's compared with its own position (_read_from says
    which targets are never idle)."""
    from lfc_change_source.cdc_log import EVENT, SEQUENCES, SLICED, TEXT, read_from
    reads = {n: _read_from(srcs, _after(kept, n, to), to) for n, srcs in targets.items()}
    want = {n: r for n, r in reads.items() if r is not None}

    def later(kind, a, b):   # a position kind's order: text compared as text
        return str(a) > str(b) if kind in TEXT else int(a) > int(b)
    newest: dict = {}
    every = [x for r in want.values() for x in r]
    for log in dict.fromkeys(x[0] for x in every):
        fq, kind = log
        seq = SEQUENCES[kind]
        for grouped in (True, False):
            part = [x for x in every if x[0] == log and (x[2] is not None) == grouped]
            if not part:
                continue
            dests = list(dict.fromkeys((x[1], x[2]) for x in part))
            if grouped:   # each member from its earliest kept position
                lo: dict = {}
                for _, _, m, p, _ in part:
                    if m not in lo or later(kind, lo[m].value, p.value):
                        lo[m] = p
                where = _group_where(part[0][4], dests, lo, to, {})
            else:
                hi = "'" + str(to.value).replace("'", "") + "'" if kind in TEXT else str(int(to.value))
                where = f"destination IN ({', '.join(_lit(d) for d, _ in dests)}) AND {seq} <= {hi}"
            # the round slice when it holds every read's events (each from its own position: read_from)
            got = read_from(fq, kind, [(x[1], x[3]) for x in part], to) if all(
                type(x[4]) in SLICED and x[4].keys for x in part) else fq
            rows = session.sql(f"SELECT destination, max({seq}) FROM {got} WHERE {where} AND {EVENT} "
                               "GROUP BY destination").collect()
            newest.update({(fq, r[0]): r[1] for r in rows if r[1] is not None})

    def moved_on(x):
        (fq, kind), d, _, p, _ = x
        return (fq, d) in newest and later(kind, newest[(fq, d)], p.value)
    return {n for n, r in want.items() if not any(moved_on(x) for x in r)}


def apply(session, tables: dict, schema: str, to, threads: int = 16, changed_schema: list | None = None) -> dict:
    """Each table: one MERGE of its changes after its kept position up to `to`; a table with only_changed and no
    event past its position is skipped. {name: (rows, seconds)} for the tables merged."""
    done = _each(session, apply_statements(session, tables, schema, to, changed_schema), threads)
    _save(session, schema, [(n, *_at(to), r, s, tables[n].snapshot_table) for n, (r, s) in done.items()])
    return done


def apply_statements(session, tables: dict, schema: str, to, changed_schema: list | None = None,
                     st: dict | None = None, quiet: set | None = None) -> dict:
    """apply()'s statements, {name: SQL}, not run (st: state() read already; quiet: idle() found already, else
    found here): run() runs them with the round's others."""
    st = st if st is not None else state(session, schema)
    skip_ok = {n: t for n, t in tables.items() if t.only_changed}
    todo = {n: t for n, t in tables.items() if not t.only_changed}
    kept = positions(session, schema, st)
    moving = changed(session, skip_ok, schema, to, kept) if quiet is None else [n for n in skip_ok if n not in quiet]
    todo.update({n: skip_ok[n] for n in moving})
    redo = set(renewed(tables, snapshots(session, schema, st)))      # a new snapshot table: rebuilt from it and the log
    redo |= set(changed_schema or ()) & set(tables)                    # a schema change: rebuilt from the log too

    def after(n):
        return _after(kept, n, to)
    rebuilt = aligned(session, {n: tables[n] for n in redo})
    stmts = {n: (late_build_sql if late_of(rebuilt[n].src) else build_sql)(rebuilt[n], _target(schema, n), to)
             for n in redo}
    stmts.update({n: (late_merge_sql(t.src, _target(schema, n), after(n), to, t.position) if late_of(t.src) else
                      merge_sql(t.src, _target(schema, n), after(n), to))
                  for n, t in todo.items() if n not in redo})
    return stmts


def shared_changes_sql(members: list, after, to, floors: dict | None = None) -> str:
    """Every member's change events after `after` up to `to` in one scan of the log they share: destination, k (the
    key the landing filled in, as text), data (the event's row, row_sql: the same expression for every table of a
    transport), _op, _seq. A member's snapshot is its snapshot table, read by its view. No expression a table, so a
    group's size isn't bound by its SQL. floors: {destination: its snapshot's position}: a member's events at or
    before it are left out (its snapshot holds them; a log can hold older history with gaps, e.g. events of an earlier
    gateway whose later deletes never landed), as merge does."""
    from lfc_change_source.cdc_log import EVENT, SEQUENCES, read_table
    from lfc_change_source.contract import DELETE, OP, SEQ, UPSERT
    one = members[0]
    bad = [m.table for m in members if m.fq != one.fq or m.seq != one.seq or m.row_sql() != one.row_sql()
           or not m.keys]
    if bad:
        raise ValueError(f"shared: every table in a group needs keys and the same log, position kind and transport: "
                         f"{bad[:5]}")
    if one.by_version:   # the version bound: the feed's rows, each destination bounded by its own version (_version_group_sql)
        return _version_group_sql(members, after, to, floors or {})
    seq = SEQUENCES[one.seq]
    dests = [x for m in members for x in _member_dests(m)]
    log = read_table(members, after, to)
    if isinstance(after, dict) or isinstance(to, dict):   # table groups: each member from its own range and floor
        return (f"SELECT destination, key::STRING AS k, {one.row_sql()} AS data, "
                f"CASE operation WHEN 'delete' THEN '{DELETE}' ELSE '{UPSERT}' END AS {OP}, "
                f"named_struct('v', {seq}, 'o', CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS {SEQ} "
                f"FROM {log} WHERE {_group_where(one, dests, after, to, floors or {})} AND {EVENT}")
    lo, hi = one.position_sql(after), one.position_sql(to)
    where = [f"destination IN ({', '.join(_lit(d) for d, _ in dests)})", EVENT] + \
        ([f"{seq} > {lo}"] if lo is not None else []) + ([f"{seq} <= {hi}"] if hi is not None else [])
    fl = {d: one.position_sql(p) for d, p in (floors or {}).items() if p is not None}
    if fl:   # each member from its own snapshot on; a member without one: from the log's start
        rest = [d for d, _ in dests if d not in fl]
        parts = [f"(destination = {_lit(d)} AND {seq} > {v})" for d, v in fl.items()] + (
            [f"destination IN ({', '.join(_lit(d) for d in rest)})"] if rest else [])
        where.append("(" + " OR ".join(parts) + ")")
    return (f"SELECT destination, key::STRING AS k, {one.row_sql()} AS data, "
            f"CASE operation WHEN 'delete' THEN '{DELETE}' ELSE '{UPSERT}' END AS {OP}, "
            f"named_struct('v', {seq}, 'o', CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS {SEQ} "
            f"FROM {log} WHERE {' AND '.join(where)}")



def _version_group_sql(members: list, after, to, floors: dict) -> str:
    """shared_changes_sql on the version bound: the changes of one log's commits, read once from the lowest member's
    version (after) up to the round's (to, one log), each destination kept past its own member's version (_commit_version
    > its version: a member's newer version, or one not yet read, is its own), and past its snapshot's sequence where it
    has one (the snapshot handoff: a change at or below the snapshot's sequence is in the snapshot). A destination with
    no position for `to` has nothing landed for it and is left out."""
    from lfc_change_source.cdc_log import EVENT, SEQUENCES, TEXT, VERSION_KIND, ordered, ordered_value
    from lfc_change_source.contract import DELETE, OP, SEQ, UPSERT, Position
    from lfc_change_source.group_log import member_at
    one = members[0]
    for p in [member_at(to, s) for _, s in _member_dests(one)] + [member_at(after, s) for _, s in _member_dests(one)]:
        if p is not None and p.kind != VERSION_KIND:   # a group kept before the bound: its sequence positions aren't versions
            raise ValueError(f"{one.table}: a position of kind {p.kind} on the version bound (a sequence kept before it): "
                             "rebuild the table group")
    dests = [x for m in members for x in _member_dests(m) if member_at(to, x[1]) is not None]
    if not dests:   # nothing landed for any of them: no rows (the feed not read)
        return _empty_group_sql(one)
    hi = max(int(member_at(to, s).value) for _, s in dests)
    lows = {d: member_at(after, s) for d, s in dests}
    lo = None if any(p is None for p in lows.values()) else min(int(p.value) for p in lows.values())
    if lo is not None and hi <= lo:   # nothing past every member's version: the feed's shape, no rows
        return _empty_group_sql(one)
    feed = one._feed(Position("log_version", str(lo)) if lo is not None else None, Position("log_version", str(hi)))
    names = ", ".join(_lit(d) for d, _ in dests)
    clauses = [f"destination IN ({names})", "_commit_version <= " + str(hi)]
    ver = {d: (int(p.value) if p is not None else -1) for d, p in lows.items()}
    clauses.append("_commit_version > coalesce(try_element_at(map(" + ", ".join(f"{_lit(d)}, {v}" for d, v in ver.items())
                   + "), destination), -1)")
    for d, p in floors.items():   # a snapshot's position is a sequence; a version among them isn't comparable with one
        if p is not None and p.kind == VERSION_KIND:
            raise ValueError(f"{d}: a snapshot position of the version kind on the version bound; rebuild the table group")
    fl = {d: p.value for d, p in floors.items() if p is not None and d in dict(dests)}
    if fl:
        lit = (lambda v: _lit(ordered_value(one.seq, v))) if one.seq in TEXT else (lambda v: str(int(v)))
        fmap = "map(" + ", ".join(f"{_lit(d)}, {lit(v)}" for d, v in fl.items()) + ")"
        seq = ordered(one.seq, SEQUENCES[one.seq])
        clauses.append(f"(try_element_at({fmap}, destination) IS NULL OR {seq} > try_element_at({fmap}, destination))")
    seq = ordered(one.seq, SEQUENCES[one.seq])
    return (f"SELECT destination, key::STRING AS k, {one.row_sql()} AS data, "
            f"CASE operation WHEN 'delete' THEN '{DELETE}' ELSE '{UPSERT}' END AS {OP}, "
            f"named_struct('v', {seq}, 'o', CASE operation WHEN 'delete' THEN 0 ELSE 1 END) AS {SEQ} "
            f"FROM {feed} WHERE {' AND '.join(clauses)} AND {EVENT}")


def _group_where(one, dests: list, after, to, floors: dict) -> str:
    """shared_changes_sql's condition for table groups: each destination's events after its member's position and its
    own snapshot's (floors), up to its member's `to`, in SQL that grows with the members, not tables x members
    (docs/design-n1-silver.md S9: 33 tables x 200 members took 117 s to plan as a clause a destination, 0.8 s so).
    With every destination <member>.<table> and the members alike in their dots: the member is the destination's
    first parts, the bounds maps by member, a floor only where it's still ahead of its member's position, and the
    destinations named as members x tables when that's all of them. Else the bounds are maps by destination."""
    from lfc_change_source.cdc_log import SEQUENCES, TEXT, CdcLog
    from lfc_change_source.group_log import member_at
    seq, lit = SEQUENCES[one.seq], (lambda p: CdcLog._kind(one, p))

    def later(a, b):   # positions of one kind: text compared as text
        return (a.value > b.value) if one.seq in TEXT else int(a.value) > int(b.value)

    def lookup(kv: dict, key: str) -> str | None:
        if all(v is None for v in kv.values()):
            return None
        return "try_element_at(map(" + ", ".join(f"{_lit(k)}, {v if v is not None else 'NULL'}" for k, v in
                                                 kv.items()) + f"), {key})"

    def bound(x, op):
        return f"({x} IS NULL OR {seq} {op} {x})" if x is not None else None

    names = list(dict.fromkeys(s for _, s in dests))
    dots = {s.count(".") for s in names}
    cut = len(dots) == 1 and all(s is not None and d.startswith(s + ".") and "." not in d[len(s) + 1:] for d, s in dests)
    if not cut:
        lo = lookup({d: lit(_latest(member_at(after, s), floors.get(d), later)) for d, s in dests}, "destination")
        hi = lookup({d: lit(member_at(to, s)) for d, s in dests}, "destination")
        return " AND ".join([f"destination IN ({', '.join(_lit(d) for d, _ in dests)})"]
                            + [b for b in (bound(lo, ">"), bound(hi, "<=")) if b])
    member = f"substring_index(destination, '.', {dots.pop() + 1})"
    lo = lookup({s: lit(member_at(after, s)) for s in names}, member)
    ahead = {d: lit(floors[d]) for d, s in dests if floors.get(d) is not None
             and (member_at(after, s) is None or later(floors[d], member_at(after, s)))}
    if ahead:   # a member's snapshot past its position (its first rounds): its own floor
        lo = f"greatest({', '.join([lo or 'NULL'] + _floor_lookups(dests, ahead, lookup, member))})"
    hi = lookup({s: lit(member_at(to, s)) for s in names}, member)
    tables = list(dict.fromkeys(d[len(s) + 1:] for d, s in dests))
    if {(s, d[len(s) + 1:]) for d, s in dests} == {(s, t) for s in names for t in tables}:
        where = [f"{member} IN ({', '.join(_lit(s) for s in names)})",
                 f"substring_index(destination, '.', -1) IN ({', '.join(_lit(t) for t in tables)})",
                 f"destination BETWEEN {_lit(min(d for d, _ in dests))} AND {_lit(max(d for d, _ in dests))}"]
    else:   # a member lacks a table, or has one only in another group: every destination named
        where = [f"destination IN ({', '.join(_lit(d) for d, _ in dests)})"]
    return " AND ".join(where + [b for b in (bound(lo, ">"), bound(hi, "<=")) if b])


def _floor_lookups(dests: list, ahead: dict, lookup, member: str) -> list:
    """The floors ahead of their member's position as map lookups: by member for a member whose every destination has
    the same one (a shared snapshot: one position a source), by destination for the rest. A map a destination is
    members x tables entries (its planning time growing faster than its entries); by
    member, members entries."""
    of: dict = {}
    for d, s in dests:
        of.setdefault(s, []).append(d)
    whole = {s: ahead[ds[0]] for s, ds in of.items()
             if all(d in ahead for d in ds) and len({ahead[d] for d in ds}) == 1}
    rest = {d: v for d, v in ahead.items() if dict(dests).get(d) not in whole}
    return [x for x in (lookup(whole, member) if whole else None, lookup(rest, "destination") if rest else None) if x]


def _latest(a, b, later):
    """The later of two positions (None: none)."""
    return b if a is None or (b is not None and later(b, a)) else a


def missing_keys(session, members: list) -> int:
    """Members' events with no key (landed before the landing filled keys in: land.backfill_keys fills them)."""
    one = members[0]
    from lfc_change_source.cdc_log import EVENT
    r = session.sql(f"SELECT count(*) FROM {one.fq} WHERE destination IN "
                    f"({', '.join(_lit(d) for m in members for d, _ in _member_dests(m))}) AND {EVENT} AND key IS NULL"
                    ).collect()
    return int(r[0][0]) if r else 0


def shared_view_sql(t: Table, schema: str, target: str) -> str:
    """A member's typed view: its rows in the group's table (each key's last change, typed as its source types them:
    stored_values; a delete kept as a marker), and its snapshot table's rows for the keys the group hasn't changed or
    deleted (matched by the key typed from the group's stored key: stored_key_values). The view is a table's own SQL;
    the group's table and MERGE stay the same for every member."""
    if hasattr(t.src, "members"):
        return _group_view_sql(t, schema, target)
    g, d = _target(schema, SHARED.format(group=t.group or "0")), _lit(t.src.destination)
    cols = ", ".join(f"{e} AS {_q(c)}" for c, e in t.src.stored_values("data").items())
    live = f"SELECT {cols} FROM {g} WHERE destination = {d} AND NOT coalesce(deleted, false)"
    about = _lit(TABLE_COMMENTS["shared"])
    if not t.snapshot_table:
        return f"CREATE OR REPLACE VIEW {target} COMMENT {about} AS {live}"
    same = " AND ".join(f"{e} <=> s.{_q(c)}" for c, e in t.src.stored_key_values("x.k").items())
    snap = (f"SELECT {', '.join(f'CAST(s.{_q(c)} AS {ty}) AS {_q(c)}' for c, ty in t.src.columns.items())} "
            f"FROM {t.snapshot_table} s WHERE NOT EXISTS "
            f"(SELECT 1 FROM {g} x WHERE x.destination = {d} AND {same})")
    return f"CREATE OR REPLACE VIEW {target} COMMENT {about} AS {live} UNION ALL {snap}"



def _empty_group_sql(one) -> str:
    """shared_changes_sql's rows as none: the same columns and types (_seq's v is the sequence's own), the log not read."""
    from lfc_change_source.cdc_log import SEQUENCES, ordered
    from lfc_change_source.contract import OP, SEQ, UPSERT
    return (f"SELECT destination, key::STRING AS k, {one.row_sql()} AS data, '{UPSERT}' AS {OP}, "
            f"named_struct('v', {ordered(one.seq, SEQUENCES[one.seq])}, 'o', 1) AS {SEQ} FROM {one.fq} WHERE false")


def _member_dests(src) -> list:
    """[(destination, _source)] a source's events are under: a table group's members, else its one (_source None)."""
    if hasattr(src, "members"):
        return [(d, sname) for sname, d in src.members.items()]
    return [(src.destination, None)]


def _floors(t) -> dict:
    """{destination: its snapshot's position} of a Table's snapshot-built members (a table group's each its own)."""
    from lfc_change_source.group_log import member_at
    if not hasattr(t.src, "members"):
        return {t.src.destination: t.position} if t.snapshot_table and t.position is not None else {}
    snaps = t.snapshot_table if isinstance(t.snapshot_table, dict) else {}
    return {d: member_at(t.position, sname) for d, sname in _member_dests(t.src)
            if snaps.get(sname) and member_at(t.position, sname) is not None}


def _group_view_sql(t: Table, schema: str, target: str) -> str:
    """A table group's typed view over the shared table: each member's rows, with its _source (from its
    destination), and each member's snapshot rows for the keys the group hasn't changed or deleted."""
    from lfc_change_source.group_log import SOURCE
    g = _target(schema, SHARED.format(group=t.group or "0"))
    dests = _member_dests(t.src)
    own = getattr(t.src, "own_view", False)   # a per-member table: the member's columns only (no _source)
    case = "CASE destination " + " ".join(f"WHEN {_lit(d)} THEN {_lit(sname)}" for d, sname in dests) + \
        f" END AS {_q(SOURCE)}"
    cols = ", ".join(f"{e} AS {_q(c)}" for c, e in t.src.stored_values("data").items())
    head = cols if own else f"{case}, {cols}"
    live = (f"SELECT {head} FROM {g} WHERE destination IN ({', '.join(_lit(d) for d, _ in dests)}) "
            "AND NOT coalesce(deleted, false)")
    snaps = t.snapshot_table if isinstance(t.snapshot_table, dict) else {}
    by: dict = {}   # {snapshot table: [(destination, _source)]}: a table the members share read in one branch
    for d, sname in dests:
        if snaps.get(sname):
            by.setdefault(snaps[sname], []).append((d, sname))
    same = " AND ".join(f"{e} <=> s.{_q(c)}" for c, e in t.src.stored_key_values("x.k").items())
    typed = ", ".join(f"CAST(s.{_q(c)} AS {ty}) AS {_q(c)}" for c, ty in t.src.columns.items() if not (own and c == SOURCE))
    parts = [live]
    for table, ms in by.items():
        snap = t._member_snapshot(ms[0][1] if len(ms) == 1 else [s for _, s in ms], table)
        parts.append(f"SELECT {typed} FROM ({snap}) s WHERE NOT EXISTS "
                     f"(SELECT 1 FROM {g} x WHERE {_member_match(ms, SOURCE)} AND {same})")
    return f"CREATE OR REPLACE VIEW {target} COMMENT {_lit(TABLE_COMMENTS['shared'])} AS {' UNION ALL '.join(parts)}"


def _member_match(ms: list, source: str) -> str:
    """A group's row x is a snapshot row s's member (SQL), ms its [(destination, _source)] sharing one snapshot table:
    one member its destination; several, x.destination from s's _source (one anti join for all of them, not one a
    member: a view's cost and size stay flat in members): <_source><suffix> when every member's destination is, else
    by a CASE over the destinations."""
    if len(ms) == 1:
        return f"x.destination = {_lit(ms[0][0])}"
    suffix = ms[0][0][len(ms[0][1]):] if ms[0][0].startswith(ms[0][1]) else None
    if suffix is not None and all(d == s + suffix for d, s in ms):
        return f"x.destination = concat(s.{_q(source)}, {_lit(suffix)})"
    case = "CASE x.destination " + " ".join(f"WHEN {_lit(d)} THEN {_lit(s)}" for d, s in ms) + " END"
    return f"x.destination IN ({', '.join(_lit(d) for d, _ in ms)}) AND {case} = s.{_q(source)}"


def _groups(tables: dict) -> dict:
    out: dict = {}
    for n, t in tables.items():
        if getattr(t.src, "edges", None):   # derived changes (fk) aren't in the raw log a group reads
            raise ValueError(f"{n}: a table with foreign key actions needs a table of its own (Policy.own_table)")
        out.setdefault(t.group or "0", {})[n] = t
    return out



def ensure_shared_comments(session, schema: str) -> list:
    """Every shared group's table in `schema` (_latest_merged_<group>, or _shared_<group> from before) given the
    comments it lacks (one made before them): the statements run."""
    from lfc_change_source import comments
    cat, sch = [x.strip("`").replace("``", "`") for x in schema.split("`.`")]
    rows = session.sql(f"SELECT table_name FROM {_q(cat)}.information_schema.tables WHERE table_schema = {_lit(sch)} "
                       "AND (table_name LIKE '\\_latest\\_merged\\_%' OR table_name LIKE '\\_shared\\_%')").collect()
    out = []
    for r in rows:
        out += comments.ensure(session, _target(schema, r[0]), SHARED_COMMENTS, SHARED_COMMENT)
    return out


def ensure_table_comments(session, schema: str) -> list:
    """Every silver table and view in `schema` that _flowthrough routes, and its __history, given the table comment
    its method says (TABLE_COMMENTS; history.COMMENT), when one made before them lacks it (a DESCRIBE each): the
    statements run. A schema without _flowthrough: nothing."""
    from lfc_change_source import comments

    from . import history
    try:
        rows = session.sql(f"SELECT name, route FROM {schema}.`_flowthrough`").collect()
    except Exception as e:  # noqa: BLE001  Spark's AnalysisException or the warehouse's RuntimeError
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e):
            return []
        raise
    out = []
    for name, route in rows:
        r = json.loads(route or "{}")
        method = FROM_ROUTE.get(r.get("silver"), (None,))[0]
        if method in TABLE_COMMENTS:
            out += comments.ensure(session, _target(schema, name), {}, TABLE_COMMENTS[method])
        if r.get("history"):
            out += comments.ensure(session, _target(schema, name + history.SUFFIX), {}, history.COMMENT)
    return out

def kinds(session, schema: str, names: list) -> dict:
    """{name (lower-case): "VIEW" | "TABLE"} for those of `names` that exist in `schema`."""
    if not names:
        return {}
    cat, sch = [x.strip("`").replace("``", "`") for x in schema.split("`.`")]
    rows = session.sql(f"SELECT table_name, table_type FROM {_q(cat)}.information_schema.tables WHERE table_schema = "
                       f"{_lit(sch)} AND table_name IN ({', '.join(_lit(n.lower()) for n in names)})").collect()
    return {r[0].lower(): ("VIEW" if r[1] == "VIEW" else "TABLE") for r in rows}


def _shared_views(session, schema: str, names: list) -> set:
    """Those of `names` (lower-case) that are a shared member's view: its definition reads the group's
    _latest_merged_ table (or, built before, _shared_; a plain view reads the log)."""
    if not names:
        return set()
    cat, sch = [x.strip("`").replace("``", "`") for x in schema.split("`.`")]
    rows = session.sql(f"SELECT table_name, view_definition FROM {_q(cat)}.information_schema.views WHERE table_schema = "
                       f"{_lit(sch)} AND table_name IN ({', '.join(_lit(n.lower()) for n in names)})").collect()
    return {r[0].lower() for r in rows if any(x in str(r[1] or "") for x in ("_latest_merged_", OLD_SHARED))}


def method_changed(session, tables: dict, schema: str, objs: dict | None = None) -> dict:
    """{method: [names]} of the tables whose object here is another method's (the plan moved them): a view or a
    shared member's view now merged; a merged table now a view or a shared member; a plain view now a shared member
    or the other way (both views: told apart by what the view reads). Each is rebuilt in its new form, never MERGEd
    into or left reading the old source. (merge and append are both tables; a table moves between them only when its
    key changes, rebuilt as a schema change.)"""
    have = ({n: o["kind"] for n, o in objs.items() if n in {x.lower() for x in tables}} if objs is not None else
            kinds(session, schema, list(tables)))
    want = {"shared": "VIEW", "view": "VIEW", "merge": "TABLE", "append": "TABLE"}
    views = [n for n, t in tables.items() if have.get(n.lower()) == "VIEW" and t.method in ("shared", "view")]
    shared_now = _shared_views(session, schema, views)
    out: dict = {}
    for n, t in tables.items():
        k = have.get(n.lower())
        if not k or t.method not in want:
            continue
        if k != want[t.method] or (k == "VIEW" and (t.method == "shared") != (n.lower() in shared_now)):
            out.setdefault(t.method, []).append(n)
    return out


def _drop_tables(session, schema: str, names: list) -> None:
    """Drop those of `names` that are tables, not views (a table moved into a group: its view takes the name)."""
    _drop_kind(session, schema, names, view=False)


def _drop_kind(session, schema: str, names: list, view: bool) -> None:
    """Drop those of `names` that are views (view) or tables (not view), leaving the other kind: DROP VIEW refuses a
    table and DROP TABLE a view."""
    if not names:
        return
    cat, sch = [x.strip("`").replace("``", "`") for x in schema.split("`.`")]
    rows = session.sql(f"SELECT table_name FROM {_q(cat)}.information_schema.tables WHERE table_schema = {_lit(sch)} "
                       f"AND table_type {'=' if view else '<>'} 'VIEW' "
                       f"AND table_name IN ({', '.join(_lit(n.lower()) for n in names)})").collect()
    for r in rows:
        session.sql(f"DROP {'VIEW' if view else 'TABLE'} {_target(schema, r[0])}").collect()


def build_shared(session, tables: dict, schema: str, to, threads: int = 16) -> dict:
    """Each group's table from its members' current rows up to `to`, a view per member, the group kept at `to`.
    {group: (members, seconds)}."""
    ensure_state(session, schema)
    groups = _groups(tables)

    for g, members in groups.items():
        n = missing_keys(session, [m.src for m in members.values()])
        if n:
            raise ValueError(f"shared group {g}: {n:,} events with no key: land with keys (lfc_change_source "
                             "land.gateway_keys), or fill them in (land.backfill_keys)")

    with ThreadPoolExecutor(threads) as pool:
        done = dict(pool.map(lambda kv: (kv[0], _build_group(session, schema, kv[0], kv[1], to)), groups.items()))
    _drop_tables(session, schema, list(tables))
    _member_views(session, tables, schema, to, threads)
    _save(session, schema, [(SHARED.format(group=g), *_at(to), n, s) for g, (n, s) in done.items()])
    return done


def _member_views(session, tables: dict, schema: str, to, threads: int) -> None:
    """Each member's view, and its snapshot table recorded (a different one later: the view recreated, no rebuild)."""
    done = _each(session, {n: shared_view_sql(t, schema, _target(schema, n)) for n, t in tables.items()}, threads)
    _save(session, schema, [(n, *_at(to), 0, s, tables[n].snapshot_table) for n, (_, s) in done.items()])


def _ensure_deleted(session, target: str, late: str | None = None) -> set:
    """A group's table given the columns a round writes: deleted (a table built before delete markers), and _seq
    for a late group (late: its v's SQL type, BIGINT or STRING for a text sequence; a table built without it: NULL, its
    keys' next changes apply). Its columns, lowercase (empty: not built yet, the build makes them)."""
    from lfc_change_source.contract import SEQ
    try:
        rows = session.sql(f"DESCRIBE {target}").collect()
    except Exception:  # noqa: BLE001  not built yet: the build makes the columns
        return set()
    cols = {r[0].lower() for r in rows}
    have = {r[0].lower(): str(r[1]).lower() for r in rows if len(r) > 1}   # a describe's type, where it gives one
    seq = SEQ.strip("`").lower()
    if cols and late and seq in have and f"v:{late.lower()}" not in have[seq]:
        raise ValueError(f"{target}: its _seq is {have[seq]}, not {late} for this sequence: rebuild the table group")
    if cols and "deleted" not in cols:
        session.sql(f"ALTER TABLE {target} ADD COLUMNS (deleted BOOLEAN)").collect()
    if cols and late and SEQ.strip("`").lower() not in cols:
        session.sql(f"ALTER TABLE {target} ADD COLUMNS ({SEQ} STRUCT<v: {late}, o: INT>)").collect()
        cols.add(SEQ.strip("`").lower())
    return cols


def _late_group(members) -> int:
    """How far below its kept position a group's events can land: its members' largest CdcLog.late (0: none)."""
    return max([late_of(m.src) for m in members] or [0])


def _seq_type(members) -> str | None:
    """The SQL type of a late group's _seq value (v): STRING for a text sequence (a gateway's cursor), BIGINT for a
    number; None for a group that isn't late."""
    from lfc_change_source.cdc_log import TEXT
    if not _late_group(members):
        return None
    return "STRING" if any(m.src.seq in TEXT for m in members) else "BIGINT"


def _build_group(session, schema: str, g: str, members: dict, to) -> tuple:
    """A group's table from its members' changes up to `to`: each key's last change, a delete kept as a marker (it
    hides the key's snapshot row). (members, seconds)."""
    from lfc_change_source.contract import DELETE, OP, SEQ, last_change_sql
    t0 = time.time()
    floors = {d: p for m in members.values() for d, p in _floors(m).items()}
    cur = last_change_sql(shared_changes_sql([m.src for m in members.values()], None, to, floors), ["destination", "k"])
    by = cluster_by(["destination", "k"]) or "CLUSTER BY (destination) "
    seq = f", {SEQ}" if _late_group(members.values()) else ""   # a late group: each row's change, to apply only newer
    session.sql(f"CREATE OR REPLACE TABLE {_target(schema, SHARED.format(group=g))} {by}AS "
                f"SELECT destination, k, data, {OP} = '{DELETE}' AS deleted{seq} FROM ({cur})").collect()
    from lfc_change_source import comments
    comments.ensure(session, _target(schema, SHARED.format(group=g)), SHARED_COMMENTS, SHARED_COMMENT)   # REPLACE drops them
    return len(members), time.time() - t0




def cell_targets(tables: dict) -> dict:
    """idle()'s targets for the shared cell: {its group's table (SHARED): every member's source}."""
    return {SHARED.format(group=g): [m.src for m in ms.values()] for g, ms in _groups(tables).items()}


def apply_shared(session, tables: dict, schema: str, to, threads: int = 16, rejoin: list | None = None,
                 quiet: set | None = None) -> dict:
    """One MERGE a group: each key's last change after the group's kept position up to `to` (a delete: its marker).
    A member whose snapshot table changed gets its view recreated. A group with no event past its kept position
    (idle(); quiet: found already, else found here) and no member renewed or joining is left as it is, its position
    too. A late group (a member's CdcLog.late) reads `late` below its kept position again and applies a key's change
    only when it is newer than the one its row holds (_seq): a late event newer than the key's is applied, an older one
    or one applied already isn't. A group that isn't late clears a _seq it kept (stale once its rows change).
    {group: (rows, s)}."""
    from lfc_change_source.contract import DELETE, OP, SEQ, last_change_sql
    from lfc_change_source.group_log import shifted
    groups = _groups(tables)
    kept = positions(session, schema)
    stmts = {}
    again = list(dict.fromkeys(renewed(tables, snapshots(session, schema)) + list(rejoin or [])))
    if quiet is None:
        quiet = idle(session, cell_targets(tables), to, kept)
    groups = {g: ms for g, ms in groups.items() if SHARED.format(group=g) not in quiet or set(ms) & set(again)}
    cols = {g: _ensure_deleted(session, _target(schema, SHARED.format(group=g)), _seq_type(ms.values()))
            for g, ms in groups.items()}   # a group built before delete markers or late: the columns added
    for g, members in groups.items():   # events landed without a key would never match their row: refused
        n = missing_keys(session, [m.src for m in members.values()])
        if n:
            raise ValueError(f"shared group {g}: {n:,} events with no key: land with keys (lfc_change_source "
                             "land.gateway_keys), or fill them in (land.backfill_keys)")
    joining = set(rejoin or [])
    for n in again:   # a member's new snapshot, or one joining the group: its rows in the group rebuilt
        t = tables[n]
        has_snap = bool(t.snapshot_table) and t.position is not None
        if t.method != "shared" or (not has_snap and n not in joining):
            continue
        g = _target(schema, SHARED.format(group=t.group or "0"))
        d = ", ".join(_lit(x) for x, _ in _member_dests(t.src))   # a table group: every member's rows
        floor = _floors(t) if has_snap else None   # no snapshot: every change it has
        cur = last_change_sql(shared_changes_sql([t.src], None, to, floor), ["destination", "k"])
        seq = f", {SEQ}" if SEQ.strip("`").lower() in cols.get(t.group or "0", set()) else ""
        session.sql(f"DELETE FROM {g} WHERE destination IN ({d})").collect()
        session.sql(f"INSERT INTO {g} (destination, k, data, deleted{seq}) SELECT destination, k, data, "
                    f"{OP} = '{DELETE}'{seq} FROM ({cur})").collect()
    for g, members in groups.items():
        after = _after(kept, SHARED.format(group=g), to)   # table groups: member positions
        late = _late_group(members.values())
        if late and after is not None:   # each member's floor still holds (shared_changes_sql's floors)
            after = shifted(after, -late)
        floors = {d: p for m in members.values() for d, p in _floors(m).items()}
        c = last_change_sql(shared_changes_sql([m.src for m in members.values()], after, to, floors), ["destination", "k"])
        has = SEQ.strip("`").lower() in cols.get(g, set())
        newer = f" AND (t.{SEQ} IS NULL OR c.{SEQ} > t.{SEQ})" if late else ""
        put = (f", t.{SEQ} = c.{SEQ}" if late else f", t.{SEQ} = NULL") if has else ""
        seq = (f", {SEQ}", f", c.{SEQ}") if late else ("", "")
        stmts[g] = (f"MERGE INTO {_target(schema, SHARED.format(group=g))} t USING ({c}) c ON t.destination = "
                    f"c.destination AND t.k = c.k WHEN MATCHED{newer} THEN UPDATE SET t.data = c.data, t.deleted = "
                    f"c.{OP} = '{DELETE}'{put} WHEN NOT MATCHED THEN INSERT (destination, k, data, deleted{seq[0]}) "
                    f"VALUES (c.destination, c.k, c.data, c.{OP} = '{DELETE}'{seq[1]})")
    done = _each(session, stmts, threads)
    _save(session, schema, [(SHARED.format(group=g), *_at(to), r, s) for g, (r, s) in done.items()])
    if again:
        _member_views(session, {n: tables[n] for n in again}, schema, to, threads)
    return done




def checkpoint(session, tables: dict, schema: str, to, into: str, threads: int = 16, stamp: str | None = None) -> dict:
    """An internal resnapshot: each table's current rows as of `to` into a new snapshot table in `into` (a quoted
    catalog.schema), from silver, never the source, so a rebuild or a view starts there instead of from the first
    snapshot and every change since (and the log up to `to` can be trimmed: lfc_change_source land.trim). A MERGE
    table's copy is the table itself, a DEEP CLONE into one kept <name>__ck (a copy, not a shallow clone: VACUUM on
    silver can't break it), so each later checkpoint copies only the files changed since the last
    (findings.md#deep-clone-copies-touched-files), recorded so it isn't rebuilt; a view's or a shared member's is its
    rows in a new table, and its view is recreated over it; an AUTO CDC table's is its rows, for its pipeline's next
    start. A table group's copy is its one table (every member's rows, by _source) at the member positions `to`, the
    same copy every member's snapshot (snapshot_table {member: it}). {name: {"snapshot_table", "kind", "position"}}
    (a group's: {member: table}, and its member positions as position_text keeps them)."""
    from lfc_change_source.group_log import kind_of, position_text
    stamp = stamp or time.strftime("%Y%m%d%H%M%S", time.gmtime())
    merges = {n: t for n, t in tables.items() if t.method == "merge"}
    if merges:   # each MERGE table up to `to` first: its copy is then the table as of `to`, and the trim loses nothing
        apply(session, {n: replace(t, only_changed=False) for n, t in merges.items()}, schema, to, threads)
    new = {n: f"{into}.{_q(f'{n}__ck' + ('' if t.method == 'merge' else stamp))}" for n, t in tables.items()}
    cols = lambda t: ", ".join(_q(c) for c in t.src.columns)
    stmts = {n: (f"CREATE OR REPLACE TABLE {new[n]} DEEP CLONE {_target(schema, n)}" if t.method == "merge" else
                 f"CREATE TABLE {new[n]} COMMENT {_lit(TABLE_COMMENTS['checkpoint'])} AS SELECT {cols(t)} FROM "
                 f"({t.current_sql()})") for n, t in tables.items()}
    _each(session, stmts, threads)
    for n in merges:   # a clone keeps its table's comment: the copy's own
        session.sql(f"COMMENT ON TABLE {new[n]} IS {_lit(TABLE_COMMENTS['checkpoint'])}").collect()
    snap = {n: {m: new[n] for m in t.src.members} if hasattr(t.src, "members") else new[n] for n, t in tables.items()}
    moved = {n: replace(t, snapshot_table=snap[n], position=to) for n, t in tables.items()}
    ensure_state(session, schema)
    _save(session, schema, [(n, *_at(to), 0, 0.0, snap[n]) for n, t in moved.items() if t.method == "merge"])
    views(session, {n: t for n, t in moved.items() if t.method == "view"}, schema, threads, to)
    shared = {n: t for n, t in moved.items() if t.method == "shared"}
    if shared:
        _member_views(session, shared, schema, to, threads)
    return {n: {"snapshot_table": snap[n], "kind": kind_of(to), "position": position_text(to)} for n in tables}

def auto_cdc_tables(tables: dict, per_pipeline: int = 999, session=None) -> list:
    """The table lists for this skill's pipelines/auto_cdc_from_log.py, `per_pipeline` tables each (a pipeline takes
    at most 1,000 tables; its setup grows with its flows, paid once in continuous mode): [[{destination, target, keys,
    exprs, seq, seq_type, logs[, history, replays_s][, snapshot]}]] (a table group, n:1: destinations, its members',
    for destination, and its snapshot _group_snapshot's); logs: the change logs its events are in (its own
    after a move; a Moved source's both, each {fq, where}: the old up to the cut, the new after it); history: its SCD type 2 table (<target>_history, a keyed table with
    history), replays_s: the window a producer's restart re-sends events in (src.replays_ns), dropped from the
    history by idempotency key, key and row; a snapshot in place (snapshot_table) adds a flow streaming it in the
    pipeline, sequenced by the same type (seq_type: the position's SQL type), its columns as the snapshot table gives
    them (session: its columns read, aligned(); one it lacks, added since, is its default: the entry's "exprs")."""
    from lfc_change_source.cdc_log import SEQUENCES, TEXT
    from .history import SUFFIX
    if session is not None:
        tables = at_snapshot(session, aligned(session, tables))
    items = []
    for n, t in tables.items():
        src = t.src
        logs = [src.fq]
        if all(hasattr(src, x) for x in ("old", "new", "cut")):   # a Moved: the old log up to its cut, the new after
            cut = src.new._kind(src.cut)
            logs = [{"fq": src.old.fq, "where": f"{SEQUENCES[src.seq]} <= {cut}"},
                    {"fq": src.new.fq, "where": f"{SEQUENCES[src.seq]} > {cut}"}]
        group = hasattr(src, "members")   # a table group (n:1): every member's events, keyed by _source and key
        item = {**({"destinations": sorted(src.destinations)} if group else {"destination": src.destination}),
                "target": n, "keys": list(src.keys),
                "exprs": src.column_exprs(), "seq": SEQUENCES[src.seq],
                "seq_type": "STRING" if src.seq in TEXT else "BIGINT", "logs": logs}
        if t.history and src.keys:
            item.update(history=n + SUFFIX, replays_s=int(getattr(src, "replays_ns", 0) or 0) // 10**9)
        if t.snapshot_table and group:
            item["snapshot"] = _group_snapshot(n, t)
        elif t.snapshot_table:
            item["snapshot"] = {"table": t.snapshot_table, "columns": list(t.src.columns),
                                "position": "" if t.position is None else t.position.value}
            # typed as the change flow's columns (a column retyped since: AUTO CDC takes one type a column)
            item["snapshot"]["exprs"] = t.snapshot_exprs(typed=True)
        items.append(item)
    return [items[i:i + per_pipeline] for i in range(0, len(items), per_pipeline)]


AT = "__at"   # a snapshot table's copy as of its position (at_snapshot)


def at_snapshot(session, tables: dict) -> dict:
    """The tables with each snapshot read after its position (a replay read: remote_query, qbc) whose log carries
    before images moved to its copy as of that position, <snapshot table>__at (history.at_position: a key changed
    since takes the row before its first change, a key created since none), so AUTO CDC's snapshot flow gives each
    key's version at T, as MERGE's history does. Made once, at the first build (a table there already is kept: the
    versions at T are fixed then, and the log must hold every change up to the read by then); a table it doesn't
    change is left as it is. Given aligned() tables: the copy is made from the snapshot's projection (a column added
    since: its default), and its own columns are read (a copy made before a later column: that one its default)."""
    from .history import at_position
    out = {}
    for n, t in tables.items():
        if t.snapshot_table and at_position(t, t.snapshot_from) != t.snapshot_from:
            name = _one_snapshot(n, t)
            at = f"{name[:-1]}{AT}`" if name.endswith("`") else f"{name}{AT}"
            try:
                rows = session.sql(f"DESCRIBE TABLE {at}").collect()
                cols = tuple(str(r[0]).lower() for r in rows if r[0] and not str(r[0]).startswith("#"))
            except Exception:  # noqa: BLE001 -- not there yet: made now, from the snapshot and the log
                session.sql(f"CREATE TABLE {at} AS SELECT * FROM {at_position(t, t.snapshot_from)}").collect()
                cols = tuple(c.lower() for c in t.src.columns)
            t = replace(t, snapshot_table=at, snapshot_columns=cols)
        out[n] = t
    return out


def _one_snapshot(n: str, t) -> str:
    """The table's snapshot table: its own, or a table group's one shared table (every member's rows by _source, a
    shared snapshot: AUTO CDC streams one table a group); members with snapshot tables of their own are refused."""
    if not isinstance(t.snapshot_table, dict):
        return t.snapshot_table
    names = sorted({x for x in t.snapshot_table.values() if x})
    if len(names) != 1:
        raise ValueError(f"{n}: AUTO CDC n:1 streams one snapshot table a group, its members have {len(names)} "
                         "(a shared snapshot: zerobus_debezium --shared-snapshot)")
    return names[0]


def _group_snapshot(n: str, t) -> dict:
    """A table group's snapshot entry for auto_cdc_tables: its one table (_one_snapshot; a copy as of the position,
    at_snapshot's: a str) streamed, the members' rows (where), each column typed as the group's (_source too: a
    table of one member's rows has none, its name; a column it lacks, its default), each row at its member's position
    (position_sql: looked up by _source)."""
    from lfc_change_source.group_log import SOURCE
    table = _one_snapshot(n, t)
    cols = t.snapshot_columns
    have = set(next(iter(cols.values()), ())) if isinstance(cols, dict) else set(cols)
    defaults = getattr(t.src, "defaults", {}) or {}
    exprs, where = [], None
    for c, ty in t.src.columns.items():
        if c == SOURCE and have and SOURCE not in have:   # one member's own table
            exprs.append(f"{_lit(next(iter(t.snapshot_table)))} AS {_q(SOURCE)}")
        elif not have or c.lower() in have:
            exprs.append(f"CAST({_q(c)} AS {ty}) AS {_q(c)}")
        else:
            exprs.append(f"CAST({defaults.get(c) or 'NULL'} AS {ty}) AS {_q(c)}")
    if isinstance(t.snapshot_table, dict) and (not have or SOURCE in have):   # shared: these members' rows
        where = f"{_q(SOURCE)} IN ({', '.join(_lit(m) for m in sorted(t.src.members))})"
    return {"table": table, "columns": list(t.src.columns), "exprs": exprs, "where": where,
            "position_sql": t.src.position_sql(t.position) if t.position is not None else ""}


def auto_cdc_refresh(old: list, new: list) -> list:
    """The pipeline's tables to fully refresh when its lists go from old to new (auto_cdc_tables'): each target, and
    its history, whose entry changed (its columns' SQL after a schema change, its logs after a move, its snapshot),
    so it is rebuilt from its snapshot and every event in its logs; a new entry needs none (its first update builds
    it)."""
    was = {x["target"]: x for part in old for x in part}
    out = []
    for x in (x for part in new for x in part):
        if x["target"] in was and was[x["target"]] != x:
            out += [x["target"]] + ([x["history"]] if x.get("history") else [])
    return out


DRIFT = "schema_drift"


def record_drift(session, tables: dict, schema: str, to, threads: int = 16, source_columns: dict | None = None) -> dict:
    """Each table's drift (a change source with cast TRY_CAST: lfc_change_source CdcLog.drift_sql) after its kept
    position up to `to`, into <schema>.schema_drift: one row a table, source, kind and column, with the last position
    and a sample. What an evolution resolves (a table's new schema, then its rebuild). source_columns: drift_statements'.
    {name: (rows, seconds)}."""
    stmts = drift_statements(session, tables, schema, to, source_columns=source_columns)
    if not stmts:
        return {}
    ensure_drift(session, schema)
    return _each(session, stmts, threads)


def ensure_drift(session, schema: str) -> None:
    session.sql(f"CREATE TABLE IF NOT EXISTS {schema}.{DRIFT} (tbl STRING, _source STRING, kind STRING, col STRING, "
                "_seq STRING, sample STRING) COMMENT 'lfc_log_silver: what the change log holds that a table''s "
                "columns don''t, one row a table, source, kind and column'").collect()


def drift_found(session, tables: dict, schema: str, to, kept: dict | None = None,
                source_columns: dict | None = None) -> dict:
    """{name: the query of its drift} (tbl, _source, kind, col, _seq, sample) after each TRY_CAST table's kept
    position up to `to`, not recorded (drift_merge records them; kept: positions() read already); {} with no TRY_CAST
    table. source_columns: {table: the source's columns now} (its schema read through the connection), a table group's
    {table: {member: its columns now}}: a column the table has and the source (member) doesn't is recorded missing for
    it, as its schema says; a member not named is left to its events. Not from the events: a
    connector can keep a dropped column in every event as null (Debezium's CockroachDB connector, 2026-12-15), which
    reads the same as a column set to null."""
    from lfc_change_source.group_log import member_at
    mine = {n: t for n, t in tables.items() if getattr(t.src, "cast", "CAST") == "TRY_CAST"}
    if not mine:
        return {}
    kept = kept if kept is not None else positions(session, schema)

    def found(n, t):
        # a table group's: member positions. A shared group's member keeps no position of its own past its first
        # build (its group's MERGE saves the group's): from the group's, else each round would read its log from there
        g = SHARED.format(group=t.group) if t.method == "shared" and getattr(t, "group", "") else None
        after = _after(kept, g if g and kept.get(g, (None, None))[1] is not None else n, to)
        dests = _member_dests(t.src) if hasattr(t.src, "members") else [(None, None)]
        who = (_lit(t.src.name) if dests[0][1] is None else
               "CASE destination " + " ".join(f"WHEN {_lit(d)} THEN {_lit(m)}" for d, m in dests) + " END")
        q = (f"SELECT {_lit(n)} AS tbl, {who} AS _source, kind, col, CAST(max(seq) AS STRING) AS _seq, "
             f"max_by(sample, seq) AS sample FROM ({t.src.drift_sql(after, to)}) GROUP BY "
             f"{'kind, col' if dests[0][1] is None else '2, kind, col'}")
        now = (source_columns or {}).get(n)
        now = now if isinstance(now, dict) else {m: now for _, m in dests}   # one source's: a table's, not a group's
        gone = {m: [c for c in t.src.columns if c.lower() not in have and c not in t.src.keys]
                for _, m in dests for have in [{c.lower() for c in now.get(m) or ()}] if have}
        gone = {m: cs for m, cs in gone.items() if cs}
        if gone:   # the source's schema: dropped there (an event's null can't say so); a group's, each member's own
            mine = " OR ".join(f"col IN ({', '.join(_lit(c) for c in cs)})" if m is None else
                               f"(_source = {_lit(m)} AND col IN ({', '.join(_lit(c) for c in cs)}))"
                               for m, cs in gone.items())
            q = f"SELECT * FROM ({q}) WHERE NOT (kind = 'missing' AND {mine if len(gone) == 1 else f'({mine})'})" \
                + "".join(f" UNION ALL SELECT {_lit(n)}, {_lit(t.src.name if m is None else m)}, 'missing', {_lit(c)}, "
                          f"{_lit(str(member_at(to, m).value if m is not None else to.value))}, "
                          f"{_lit('not in the source schema')} " for m, cs in gone.items() for c in cs)
        return q
    return {n: found(n, t) for n, t in mine.items()}


def drift_merge(schema: str, found: list) -> str:
    """One MERGE recording many tables' drift (drift_found's queries) in <schema>.schema_drift: a statement a schema
    a round instead of one a table."""
    return (f"MERGE INTO {schema}.{DRIFT} d USING ({' UNION ALL '.join(f'SELECT * FROM ({q})' for q in found)}) f "
            "ON d.tbl = f.tbl AND d._source = f._source AND d.kind = f.kind AND d.col = f.col "
            "WHEN MATCHED THEN UPDATE SET d._seq = f._seq, d.sample = f.sample WHEN NOT MATCHED THEN INSERT *")


def drift_statements(session, tables: dict, schema: str, to, kept: dict | None = None,
                     source_columns: dict | None = None) -> dict:
    """record_drift()'s MERGEs, {name: SQL}, one a table, not run (drift_found's, each by drift_merge)."""
    return {n: drift_merge(schema, [q]) for n, q in drift_found(session, tables, schema, to, kept,
                                                                source_columns).items()}


DRIFT_CHUNK = 50   # tables one drift MERGE takes


def run(session, tables: dict, schema: str, to, threads: int = 16, first: bool = False,
        source_columns: dict | None = None) -> dict:
    """_round(), its log slices (log_slice.MODE) read for it and cleared after it."""
    from . import log_slice
    try:
        return _round(session, tables, schema, to, threads, first, source_columns)
    finally:
        log_slice.clear()


def _round(session, tables: dict, schema: str, to, threads: int = 16, first: bool = False,
           source_columns: dict | None = None) -> dict:
    """One round for every table by its method: shared groups built (with their views) on the first round, one MERGE
    a group after it; views created on the first round (and again after a schema change); merged tables built on the
    first round, merged after it (only_changed: only those with events past their position; rebuilt from the log
    after a schema change or a newer snapshot); auto_cdc tables left to their pipelines. {method: {"tables": n, "done": n, "seconds": s}} (shared: "done" counts groups)."""
    from lfc_change_source import tracing
    objs = objects(session, schema)   # one query: silver's columns and kinds, and the state tables'
    if STATE.lower() not in objs or "snapshot_table" not in objs[STATE.lower()]["columns"]:
        ensure_state(session, schema)
    st = state(session, schema)       # one read a round: every kept position and snapshot table
    kept = positions(session, schema, st)
    if not first:   # the log once: each read below takes its slice when that holds the events it wants
        from . import log_slice
        with tracing.span("log_slice", mode=log_slice.MODE):
            log_slice.update(session, tables, schema, kept, to)
    mine = {n: t for n, t in tables.items() if t.method != "auto_cdc"}
    # every table's drift, AUTO CDC's too (its pipeline applies it, this records it): an AUTO CDC table keeps no
    # position here, so its drift is read from the log's start each round (the MERGE leaves what it has as it was)
    found = drift_found(session, tables, schema, to, kept, source_columns)   # kept positions: before this round's
    if found and DRIFT not in objs:
        ensure_drift(session, schema)
    # drift reads from its table's kept position (none of its own), so it runs before any position is saved: every
    # table's here, first, DRIFT_CHUNK tables a MERGE; a chunk that fails, its tables one MERGE each, so only a table
    # whose own drift fails is held back (its position not saved, the round raises after the others are saved)
    held: list = []
    if found:
        names = list(found)
        chunks = {("drift", k): names[k:k + DRIFT_CHUNK] for k in range(0, len(names), DRIFT_CHUNK)}
        with tracing.span("drift", tables=len(names)):
            bad: list = []
            _each(session, {c: drift_merge(schema, [found[n] for n in ns]) for c, ns in chunks.items()}, threads, bad)
            alone = [n for c, _ in bad for n in chunks[c]]
            if alone:
                _each(session, {("drift", n): drift_merge(schema, [found[n]]) for n in alone}, threads, held)
    drift: dict = {}
    by = {m: {n: t for n, t in tables.items() if t.method == m} for m in METHODS}
    moved = [] if first else schema_changed(session, mine, schema, objs)
    reshaped = list(moved)   # their history too is rebuilt: its MERGE would name columns the table lacks
    bad = [n for n, t in tables.items() if t.method not in METHODS]
    if bad:
        raise ValueError(f"tables with no method here: {bad[:5]} (one of {', '.join(METHODS)})")
    out = {}
    changed = {} if first else method_changed(session, tables, schema, objs)
    # only the merged tables' batch, after the first round, can hold a table back: a failed drift of any other table
    # (saved before that batch) fails the round here, before anything is saved
    if held and (first or any(n not in by["merge"] or n in changed.get("merge", []) for (_, n), _ in held)):
        raise held[0][1]
    if changed.get("merge") or changed.get("append"):   # were views: dropped, built as tables below
        _drop_kind(session, schema, changed.get("merge", []) + changed.get("append", []), view=True)
    if changed.get("view") or changed.get("shared"):     # were tables (dropped) or the other kind of view: made below
        _drop_tables(session, schema, changed.get("view", []) + changed.get("shared", []))
    moved = list(dict.fromkeys(moved + changed.get("view", [])))
    t0 = time.time()
    rejoin = changed.get("shared", [])
    hist = {n: t for n, t in tables.items() if t.history and t.method != "auto_cdc"}   # AUTO CDC keeps its own
    from . import history
    # the targets with no event past their kept position (one grouped query a log, from the positions kept before
    # this round): a shared group, a merge_changed table or a history left as it is (S7)
    quiet = set() if first else idle(session, {
        **(cell_targets(by["shared"]) if by["shared"] else {}),
        **{n: [t.src] for n, t in by["merge"].items() if t.only_changed},
        **{n + history.SUFFIX: [t.src] for n, t in hist.items()}}, to, kept)
    done = (build_shared(session, by["shared"], schema, to, threads) if first else
            apply_shared(session, by["shared"], schema, to, threads, rejoin, quiet)) if by["shared"] else {}
    ran = {SHARED.format(group=g) for g in done}   # the quiet targets left as they are: positions moved after
    remade = [n for n in moved if n in by["shared"]]   # a member's new columns: its view over the group, again
    if remade:
        _each(session, {n: shared_view_sql(by["shared"][n], schema, _target(schema, n)) for n in remade}, threads)
    out["shared"] = {"tables": len(by["shared"]), "groups": len(_groups(by["shared"])) if by["shared"] else 0,
                     "done": len(done), "seconds": round(time.time() - t0, 1)}
    t0 = time.time()
    if by["view"] and not first:
        moved = list(dict.fromkeys(moved + renewed(by["view"], snapshots(session, schema, st))))
    done = views(session, by["view"] if first else {n: by["view"][n] for n in moved if n in by["view"]}, schema,
                 threads, to) if by["view"] else {}
    out["view"] = {"tables": len(by["view"]), "done": len(done), "seconds": round(time.time() - t0, 1)}
    t0 = time.time()
    remerge = {n: by["merge"][n] for n in changed.get("merge", [])}
    if remerge:   # moved here from another method: built from its snapshot and the log, as a first round would
        pre = {n: drift.pop(n) for n in list(drift) if n in remerge}   # its drift before build() saves its position
        if pre:
            _each(session, pre, threads)
        build(session, remerge, schema, to, threads)
    merged = {n: t for n, t in by["merge"].items() if n not in remerge}
    t1 = time.time()
    reapp = {n: by["append"][n] for n in changed.get("append", [])}
    if reapp:   # moved here from another method: built, then appended to from the next round
        appended(session, reapp, schema, to, threads, True)
    rest = {n: t for n, t in by["append"].items() if n not in reapp}
    done = appended(session, rest, schema, to, threads, first) if rest else {}
    out["append"] = {"tables": len(by["append"]), "done": len(done), "seconds": round(time.time() - t1, 1)}
    out["auto_cdc"] = {"tables": len(by["auto_cdc"]), "done": 0, "seconds": 0.0}
    t1 = time.time()
    if first:   # built: the merged tables, then their history
        with tracing.span("merge", tables=len(merged)):
            done = build(session, merged, schema, to, threads) if merged else {}
        out["merge"] = {"tables": len(by["merge"]), "done": len(done), "seconds": round(time.time() - t0, 1)}
        t1 = time.time()
        with tracing.span("history", tables=len(hist)):
            hd = history.run(session, hist, schema, to, threads, True, rebuild=reshaped) if hist else {}
        out["history"] = {"tables": len(hist), "done": len(hd), "seconds": round(time.time() - t1, 1)}
        return out
    # after the first round: every table's MERGE, its history's and its drift's at once (each reads the log, from
    # the positions kept before this round, and writes its own table), then one save of the kept positions
    stmts = {("merge", n): q for n, q in (apply_statements(session, merged, schema, to, [n for n in moved if n in merged],
                                                           st, quiet) if merged else {}).items()}
    stmts.update({("history", n): q for n, q in (history.statements(session, hist, schema, to, False, reshaped, kept,
                                                                    quiet)
                                                 if hist else {}).items()})
    stmts.update({("drift", n): q for n, q in drift.items()})
    with tracing.span("merge+history+drift", tables=len(merged), history=len(hist), drift=len(drift)):
        failed: list = []   # one statement's failure doesn't lose the others' positions: those are saved first
        done = _each(session, stmts, threads, failed) if stmts else {}
        # drift reads from its table's kept position (none of its own): a table whose drift failed stays where it was,
        # so the next round records that range again
        failed += held
        redo = {n for (k, n), _ in failed if k == "drift"}
        _save(session, schema, [(n, *_at(to), r, s, merged[n].snapshot_table)
                                for (k, n), (r, s) in done.items() if k == "merge" and n not in redo]
              + [(n, *_at(to), r, s) for (k, n), (r, s) in done.items() if k == "history"])
        if failed:
            raise failed[0][1]
        # a round with no failure: the quiet targets it left as they were (no event in their range) now kept at `to`
        ran |= {n for k, n in done if k != "drift"}
        _advance(session, schema, [q for q in quiet if q not in ran and kept.get(q, (None, None))[1] is not None], to)
    took = round(time.time() - t1, 1)
    out["merge"] = {"tables": len(by["merge"]), "done": sum(k == "merge" for k, _ in done), "seconds": took}
    out["history"] = {"tables": len(hist), "done": sum(k == "history" for k, _ in done), "seconds": took}
    return out
