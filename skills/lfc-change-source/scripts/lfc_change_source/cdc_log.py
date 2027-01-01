"""cdc_log: an append-only change log of Debezium events as a change source: one Delta table for every table (and
source), as Debezium Server writes it through its Zerobus sink (zerobus-debezium-test). Each row is one event:
`destination` (<prefix>.<schema>.<table>), `operation` (create, update, delete), `key` and `value` (VARIANT: the
event's key and its envelope, value:after, value:before, value:source). shared: one scan serves every table.

Positions are the source's own order for its changes, a kind from SEQUENCES (the event field that gives commit order:
an LSN, a binlog position, an SCN, the event time); its value is that number. A table's
snapshot is a Delta table of its own (intake, qbc), not part of this source: silver combines the two.

    from lfc_change_source.cdc_log import CdcLog
    src = CdcLog("crdb1", "`<catalog>`.`zb`.`cdc_log`", "orders", "crdb1.public.orders", keys=["id"],
                 columns={"id": "BIGINT", "total": "DECIMAL(12,2)"}, seq="ts_ns")
"""
from __future__ import annotations

import contextvars
import re
from dataclasses import dataclass, field

from . import debezium
from .contract import DELETE, OP, SEQ, UPSERT, Position, Stats, log_snapshot_sql, order_sql, quote

_MS_LSN = "COALESCE(value:source:change_lsn::STRING, value:source:commit_lsn::STRING)"   # a JSON null casts to NULL
# the event field that orders a source's changes, as a BIGINT (moved from zerobus-debezium-test's silver generator)
SEQUENCES = {
    "ts_ns": "value:ts_ns::BIGINT",
    "binlog": "CAST(regexp_extract(value:source:file::STRING, '([0-9]+)$', 1) AS BIGINT) * 17592186044416"
              " + value:source:pos::BIGINT * 4096 + COALESCE(value:source:row::BIGINT, 0)",
    "lsn": "value:source:lsn::BIGINT",
    "scn": "value:source:scn::BIGINT",
    # Oracle (LogMiner): one transaction's changes share their SCN (an insert and an update of one key, tested), so
    # the redo record's address, rs_id (0x<log seq>.<block>.<offset>, fixed-width hex), orders them within it: text
    "scn_rs": "concat(lpad(value:source:scn::STRING, 20, '0'), COALESCE(value:source:rs_id::STRING, ''))",
    "ifx_lsn": "value:source:change_lsn::BIGINT",
    "db2_lsn": "CAST(conv(substring(split_part(COALESCE(value:source:change_lsn, value:source:commit_lsn)::STRING, "
               "':', 3), -15), 16, 10) AS BIGINT)",
    # SQL Server: a change's change_lsn; a row of Debezium's own snapshot (a read event) has none, only its commit_lsn,
    # the LSN the snapshot was read at, which every later change's change_lsn is after
    "change_lsn": "CAST(conv(split_part(" + _MS_LSN + ", ':', 1), 16, 10) AS BIGINT) * 281474976710656"
                  " + CAST(conv(split_part(" + _MS_LSN + ", ':', 2), 16, 10) AS BIGINT) * 65536"
                  " + CAST(conv(split_part(" + _MS_LSN + ", ':', 3), 16, 10) AS BIGINT)",
    # a Lakeflow Connect gateway's events landed by land.gateway: its cursor, text of fixed width in commit order
    "gateway_cursor": "value:cursor.sequence::STRING",
    # a lfc_bronze landing's rows (bronze_log): the position the landing wrote, text of fixed width: the bronze table's
    # Delta commit version zero-padded to 20 digits, then o (0 for a delete, 1 otherwise), so text order is the order of
    # (version, delete before insert), as Bronze.changes_sql's _seq orders it
    "bronze_version": "value:cursor.sequence::STRING",
    # a CockroachDB changefeed's events landed by land.changefeed: the HLC, <wall ns>.<logical>, fixed width
    "hlc": "value:updated::STRING",
}
TEXT = {"gateway_cursor", "hlc", "scn_rs", "bronze_version"}   # positions compared as text
ORDER_WIDTH = 40   # a gateway cursor's text, zero-padded to this width, orders as its number ('9' before '10')


def ordered(kind: str, expr: str) -> str:
    """A position's SQL expression in its order: a gateway cursor's text padded to ORDER_WIDTH, the rest as they are."""
    return f"lpad({expr}, {ORDER_WIDTH}, '0')" if kind == "gateway_cursor" else expr


def ordered_value(kind: str, v: str) -> str:
    """A position's value (a Python string) in the order ordered() gives its SQL expression."""
    return str(v).zfill(ORDER_WIDTH) if kind == "gateway_cursor" else str(v)


def complete_sql(fq: str, seq_sql: str, group_sql: str, producer_sql: str = "", where: str = "true") -> str:
    """A query of each group's complete position in a log (g, v): the newest event's seq_sql, so every event at or
    below it has landed when one producer lands them in source order; with producer_sql (what names each producer
    that lands in order: a partition, a task, a stream), the smallest of the producers' newest, since a slower one
    can still land events below a faster one's. A producer with nothing to send keeps its place by landing a
    'resolved' row at its position; one that never landed a row for the group doesn't hold it back."""
    if not producer_sql:
        return f"SELECT {group_sql} AS g, max({seq_sql}) AS v FROM {fq} WHERE {where} GROUP BY 1"
    return (f"SELECT g, min(v) AS v FROM (SELECT {group_sql} AS g, {producer_sql} AS p, max({seq_sql}) AS v FROM {fq} "
            f"WHERE {where} GROUP BY 1, 2) GROUP BY g")


def landed_positions(session, fq: str, seq: str, producer: str, destinations: list) -> dict:
    """{destination: the value of its complete position} for each destination that has one, in one query: complete_sql
    over the log (for a kind with RESOLVED, its newest resolved mark; with producer, the smallest of the producers'
    newest). A destination with no event for it is absent."""
    dests = ", ".join(f"'{d}'" for d in destinations)
    if seq in RESOLVED:
        q = complete_sql(fq, RESOLVED[seq], "destination", where=f"destination IN ({dests}) AND operation = 'resolved'")
    else:
        q = complete_sql(fq, SEQUENCES[seq], "destination", producer, f"destination IN ({dests})")
    return {r[0]: r[1] for r in session.sql(q).collect() if r[1] is not None}


def position_of(kind: str, n) -> str:
    """A position's value of kind from a number (a snapshot's T, a start of 0), in the form the kind's events compare
    in: scn_rs's SCN zero-padded to 20 digits (with no rs_id it sorts before that SCN's changes, which carry whole rows
    and reapply harmlessly); the other kinds as the number's text."""
    if kind == "scn_rs":
        return str(n).zfill(20)
    if kind == "bronze_version":   # the version's largest text (o 1): a read after it skips every change of that version
        return str(n).zfill(20) + "1"
    return str(n)
# a kind whose transport says how far every change has arrived (CockroachDB's RESOLVED files, landed as rows)
RESOLVED = {"hlc": "value:resolved::STRING"}
EVENT = "operation <> 'resolved'"   # a change event, not a landed watermark

# The commit-version bound (the fix for events that land out of sequence order): a gateway-staged round is bounded by
# the log's Delta commit version (kind log_version), read with change data feed (table_changes, _commit_version). The
# round decides it by its sources (group_log.staged_by_gateway), not a global flag: Debezium's and the other transports'
# rounds keep today's sequence path. A log carries the feed when a gateway creates it (create_props(cdf=True)).
VERSION_KIND = "log_version"
CDF_PROPERTY = "TBLPROPERTIES (delta.enableChangeDataFeed = true)"

# DESCRIBE HISTORY's columns read here: version and operation by place (the first and fifth everywhere). Where
# operationMetrics sits differs (12 in Delta's own list, 13 on a Unity Catalog table, which adds a column before it),
# so it is found by what it holds: the row's one JSON object of num* counts (land._metrics).
H_VERSION, H_OPERATION = 0, 4


def create_props(cdf: bool = False) -> str:
    """The table property clause a change log's CREATE carries before its COMMENT: the change data feed when the log is a
    gateway's (cdf), else nothing (a log made for another transport keeps its DDL)."""
    return f" {CDF_PROPERTY}" if cdf else ""


def has_feed(session, fq: str) -> bool:
    """Whether a change log has the change data feed (a log made before the version bound doesn't)."""
    rows = session.sql(f"SHOW TBLPROPERTIES {fq} ('delta.enableChangeDataFeed')").collect()
    return bool(rows) and str(rows[0][-1]).lower() == "true"


def log_version(session, log: str) -> int | None:
    """The change log's latest version (its history), None when it has none: where a landing's count starts."""
    rows = session.sql(f"DESCRIBE HISTORY {log} LIMIT 1").collect()
    return int(rows[0][H_VERSION]) if rows else None


def round_position(session, fq: str) -> Position | None:
    """A round's `to` on the version bound: the log's newest commit as a Position of kind log_version (None: no commit).
    A log without the change data feed (made before the bound) is refused: its feed starts where it was enabled, so it
    is rebuilt with the feed, not migrated."""
    if not has_feed(session, fq):
        raise ValueError(f"{fq}: no change data feed (the log was made before the version bound): rebuild it (drop the "
                         "change log, its ledger and the silver schema, then land again): ALTER TABLE can't give the feed "
                         "to the versions written before it")
    v = log_version(session, fq)
    return Position(VERSION_KIND, str(v)) if v is not None else None


def newest_by_round(session, fq: str, rows_sql: str, bound: bool = False) -> tuple:
    """(at, rows): the newest position of each member (rows_sql's rows) with the round's position `at` (round_position;
    None unless the round is on the bound). On the bound `at` is read FIRST: every commit at or below it is in the log
    before rows is read, so rows sees a superset of the members with a commit at or below `at`, and a member absent from
    rows has nothing at or below `at`. Read the other way round, a member whose first commit lands between the two reads
    is missing from rows and would be set to `at`, skipping its commits."""
    at = round_position(session, fq) if bound else None
    return at, session.sql(rows_sql).collect()

class _RoundSlices:
    """A round's slices of change logs, {log: (slice table, position kind, {destination: floor value})}: each slice holds
    every event of its destinations past their floors, up to the round's `to` at least (lfc_log_silver log_slice writes
    them and clears them after the round). A read takes its log's slice only when the slice holds all it wants (read_from).
    Held per context (a ContextVar), not per process: a multi-landing round runs each landing's round in a thread of its
    own (applier.apply_landings), and one landing's round must neither see nor clear another's slices. A thread starts
    with none (reset); the worker threads of a round copy its context (tracing.child), so they read its slices."""

    def __init__(self):
        self._var = contextvars.ContextVar("lfc_round_slices", default=None)

    def _d(self) -> dict:
        d = self._var.get()
        if d is None:
            d = {}
            self._var.set(d)
        return d

    def reset(self) -> None:
        """This context's slices: none (a landing's round starts with its own)."""
        self._var.set({})

    def get(self, log, default=None):
        return self._d().get(log, default)

    def __getitem__(self, log):
        return self._d()[log]

    def __setitem__(self, log, value) -> None:
        self._d()[log] = value

    def __contains__(self, log) -> bool:
        return log in self._d()

    def __eq__(self, other) -> bool:
        return self._d() == other

    def __repr__(self) -> str:
        return f"SLICES({self._d()!r})"

    def clear(self) -> None:
        self._d().clear()


SLICES = _RoundSlices()


def _at_or_past(kind: str, a, b) -> bool:
    """Position value a is at or after b (text kinds compared as text)."""
    return str(a) >= str(b) if kind in TEXT else int(a) >= int(b)


def read_from(fq: str, kind: str, starts: list, to) -> str:
    """The table a read of log `fq` takes: its round slice (SLICES) when the slice holds every event the read wants,
    else the log. starts: [(destination, the position the read is after)], every destination it reads; one with no
    position (from the log's start), a destination the slice lacks or a position before its floor: the log. A read
    to the latest (to None: a view's, which outlives the round) never takes it."""
    s = SLICES.get(fq)
    if not s or s[1] != kind or not starts or to is None:
        return fq
    table, _, floors = s
    for d, p in starts:
        f = floors.get(d)
        if p is None or f is None or p.kind != kind or not _at_or_past(kind, p.value, f):
            return fq
    return table


def read_table(srcs: list, after, to) -> str:
    """The table reads of these sources (one log) after `after` up to `to` take: their log, or its round slice when it
    holds every event they want (read_from); a source of another kind of log, or keyless: the log. A table group's
    members are read from their own positions (member positions as `after`)."""
    one = srcs[0]
    if any(type(m) not in SLICED or not m.keys for m in srcs):
        return one.fq
    return read_from(one.fq, one.seq, [x for m in srcs for x in m.starts(after)], to)


# the change log's table and column comments, for both its shapes (land.ensure_log's: a gateway's files landed, a
# changefeed's; producer.zerobus_log_sql's: Debezium through Zerobus): what a person or Genie reads about a column
LOG_COMMENT = ("Append-only change log: one row per change event of a source table, for every source table it carries "
               "(Debezium through Zerobus, or a Lakeflow Connect gateway's or a CockroachDB changefeed's files landed). "
               "Rows are only added, never updated; a table's snapshot is a table of its own, not in this log. Read one "
               "table's events by destination (the log is clustered by it).")
LOG_COMMENTS = {
    "destination": "The source table the event is for: <source>.<schema>.<table> (Debezium's topic, or a "
                   "changefeed's database.schema.table) or <catalog>.<schema>.<table> (a gateway's table id).",
    "operation": "What the event is: create (an insert), update, delete; read (a row of a snapshot Debezium took "
                 "itself); resolved (a CockroachDB changefeed's mark that every change up to its time in "
                 "value:resolved has arrived: not a change of a row).",
    "key": "The changed row's key as JSON: an object by key column name (Debezium, a changefeed) or an array of the "
           "key values as text in key order (a gateway). NULL for a resolved mark or an event landed without keys.",
    "value": "The whole event as JSON. Debezium: after (the row after the change), before, op, source (the source's "
             "position: lsn, binlog file and pos, scn, ...), ts_ms and ts_ns (when Debezium read it, epoch ms and "
             "ns). A gateway: table_id, cursor.sequence (its position, text in commit order), operation, data "
             "(columns by id). A changefeed: after, before, updated (the change's HLC time) or resolved.",
    "gateway": "The landing name of the Lakeflow Connect gateway (or changefeed) whose file the event was copied "
               "from; NULL for Debezium through Zerobus.",
    "file": "The path of the change file the event was copied from; NULL for Debezium through Zerobus.",
    "target_table": "The table Debezium's Zerobus sink wrote the record to: always this log.",
    "partition": "The record's partition number as Debezium's Zerobus sink sent it; not an order of the events.",
    "idempotency_key": "A key Debezium's sink gives each record. Not unique per change (two quick updates of one row "
                       "can share it): never deduplicate by it.",
    "source_position": "The record's source offset as JSON, as Debezium's sink sent it (the position is also in "
                       "value:source).",
    "headers": "The record's headers as JSON, as Debezium's sink sent them (empty when extended headers are off).",
    "table_name": "The source table's name, the last part of destination (generated from it). A log partitioned by it: a reader of one table's events (all its sources') reads only that table's files.",
}
# a log partitioned by table (producer.zerobus_log_sql by_table): its partition column, destination's last part
TABLE_PART = "table_name"


def ensure_comments(session, log: str) -> list:
    """The change log (quoted catalog.schema.table, a table or a view over one) given LOG_COMMENTS on the columns it
    has and, a table, LOG_COMMENT: the statements run (comments.ensure)."""
    from . import comments
    have = comments.describe(session, log)
    if have is None:   # no log yet: its CREATE carries them
        return []
    return comments.ensure(session, log, LOG_COMMENTS, None if have["type"] == "VIEW" else LOG_COMMENT, have=have)


def column_sql(name: str, sql_type: str, keys: list[str], precision=None, binhex: bool = False, kind=None,
               cast: str = "CAST", default: str | None = None) -> str:
    """A column from an event: a key column from the event's key (a delete has no after image), the rest from the
    after image, as its type: Debezium's encodings decoded (debezium.typed: a date as days, a timestamp as epoch
    milli-, micro- or nanoseconds by its precision; binary as hex text with binhex; kind: a temporal kind its SQL
    type doesn't say, a time kept as STRING; cast: TRY_CAST to record drift, a value that doesn't fit becoming NULL;
    default: a column's default when the row lacks it). A key is always cast strictly."""
    if name in keys:
        return f"{debezium.typed(f'key:{name}', sql_type, kind, precision, binhex=binhex)} AS {quote(name)}"
    v = f"value:after:{name}"
    e = debezium.typed(v, sql_type, kind, precision, cast, binhex)
    if default:
        e = (f"CASE WHEN value:after IS NOT NULL AND NOT is_variant_null(value:after) AND {v} IS NULL "
             f"THEN CAST({default} AS {sql_type}) ELSE {e} END")
    return f"{e} AS {quote(name)}"


@dataclass
class CdcLog:
    name: str                       # the source (the destination's prefix)
    fq: str                         # the change log table, quoted
    table: str
    destination: str                # <prefix>.<schema>.<table> as the events name it
    keys: list[str]
    columns: dict                   # {column: SQL type}, in order
    seq: str = "ts_ns"              # a SEQUENCES kind
    exprs: dict = field(default_factory=dict)   # {column: SQL expression AS column}: a caller's own typing
    shared: bool = True
    precision: dict = field(default_factory=dict)   # {column: digits of fraction}: a temporal column's (Debezium's unit)
    binhex: bool = False                            # binary values come as hex text (binary.handling.mode=hex)
    kinds: dict = field(default_factory=dict)       # {column: temporal kind} its SQL type doesn't say (a time: STRING)
    cast: str = "CAST"                              # TRY_CAST: drift recorded, a misfit NULL (drift_sql)
    defaults: dict = field(default_factory=dict)    # {column: its default}, for a row that lacks it
    # its positions are when the producer sent each event, not the commit (CockroachDB's ts_ns): a restart re-sends
    # events under new positions within this many; history drops them (lfc_log_silver history.unreplayed). 0: none
    replays_ns: int = 0
    # its update and delete events carry the row before the change (value:before: CockroachDB's include.diff, kept
    # through the transport): a key's version at a replay snapshot's position is the row before its first change
    # after it (before_sql; lfc_log_silver history)
    before: bool = False
    # how its source captures changes, when the transport can do either: "ct" (SQL Server change tracking: each key's
    # net change a read, so a history of it keeps net versions, not every change) or "cdc"; "": the transport's own
    capture: str = ""
    # an SQL expression over a log row naming the producer whose events land in source order (a partition, a task, a
    # stream: `partition`), when several write the table's events: the watermark is then the smallest of each one's
    # newest (complete_sql); "": one producer, the newest event's
    producer: str = ""
    # how far below a read's position an event can still land, in its position kind's units (a number kind only):
    # silver reads that far back again each round and applies an event only when it is the key's newest
    # (lfc_log_silver silver.late_merge_sql, apply_shared; a history: history.merge_sql, the version before it ended at
    # it); 0: every event lands in source order, nothing read again
    late: int = 0
    # {key column: Databricks collation} (collation.of the source column's): a case- or accent-insensitive source key
    # typed STRING COLLATE <it> in columns, so every comparison silver makes on it (MERGE, joins, PARTITION BY) is the
    # source's; a key of another type, or not a key: refused
    collations: dict = field(default_factory=dict)
    # the round's bound is the log's commit version (VERSION_KIND), not the source sequence: reads take the change data
    # feed's rows (table_changes) in (after, to] and each key's newest change by seq is guarded in silver (late path)
    by_version: bool = False

    def __post_init__(self):
        if self.seq not in SEQUENCES:
            raise ValueError(f"seq {self.seq!r}: one of {', '.join(SEQUENCES)}")
        if self.collations:
            from .collation import typed
            for c, coll in self.collations.items():
                if c not in self.keys or not str(self.columns.get(c, "")).strip().upper().startswith("STRING"):
                    raise ValueError(f"{self.destination}: collation {coll} on {c}: only a STRING key takes one")
            self.columns = {c: typed(t, self.collations.get(c, "")) for c, t in self.columns.items()}
        if self.late and (self.seq in TEXT or self.late < 0):
            raise ValueError(f"{self.destination}: late needs a number position kind and late >= 0, not {self.seq} "
                             f"with {self.late}")

    def _kind(self, p: Position | None) -> str | None:
        """A position as a SQL literal of its kind (a number, or text for TEXT kinds)."""
        if p is None:
            return None
        if self.by_version:
            if p.kind != VERSION_KIND:
                raise ValueError(f"{self.destination}: on the version bound a position is a {VERSION_KIND}, not {p.kind} "
                                 "(a snapshot's sequence can't bound a version read: the snapshot handoff isn't on it yet; "
                                 "a position kept before the bound: rebuild the flowthrough state)")
            return str(int(p.value))
        if p.kind != self.seq:
            raise ValueError(f"{self.destination}: a position is a {self.seq}, not {p.kind}")
        return "'" + p.value.replace("'", "") + "'" if self.seq in TEXT else str(int(p.value))

    def column_exprs(self) -> list[str]:
        """Each column's SQL from an event (`<expression> AS <name>`), in order."""
        return [self.exprs.get(c) or column_sql(c, t, self.keys, self.precision.get(c), self.binhex, self.kinds.get(c),
                                                self.cast, self.defaults.get(c))
                for c, t in self.columns.items()]

    def drift_sql(self, after: Position | None, to: Position | None) -> str:
        """What its events after `after` up to `to` hold that its columns don't (destination, kind, col, seq, sample):
        a value its type can't hold (type), a known column without a default missing from the row (missing), a column
        it doesn't know (new). One row an event and finding."""
        items = []
        for c, t in self.columns.items():
            if c in self.keys:
                continue
            v = f"value:after:{c}"
            items.append(f"IF({v} IS NOT NULL AND NOT is_variant_null({v}) AND "
                         f"{debezium.typed(v, t, self.kinds.get(c), self.precision.get(c), 'TRY_CAST', self.binhex)} IS NULL, "
                         f"named_struct('kind', 'type', 'col', '{c}'), NULL)")
            if not self.defaults.get(c):
                items.append(f"IF({v} IS NULL, named_struct('kind', 'missing', 'col', '{c}'), NULL)")
        known = ", ".join(f"'{c}'" for c in self.columns)
        new = f"transform(array_except(json_object_keys(to_json(value:after)), array({known})), x -> named_struct('kind', 'new', 'col', x))"
        return self._drift_select(items, new, after, to)

    def _drift_select(self, items: list, new: str, after, to) -> str:
        """drift_sql's query: each finding of a read after `after` up to `to`, one row (destination, kind, col, seq,
        sample). items: SQL findings (a named_struct of kind and col, or NULL) per event; new: the array of its 'new'
        columns. Shared by CdcLog and GroupLog (one query for every member)."""
        seq = SEQUENCES[self.seq]
        none = "CAST(NULL AS STRUCT<kind: STRING, col: STRING>)"
        found = f"filter(concat(array({', '.join(items) or none}), {new}), x -> x IS NOT NULL)"
        return (f"SELECT destination, d.kind AS kind, d.col AS col, {seq} AS seq, substr(to_json(value:after), 1, 500) "
                f"AS sample FROM {self._from(after, to)} LATERAL VIEW explode({found}) e AS d WHERE {self._where(after, to)} AND "
                "value:after IS NOT NULL AND NOT is_variant_null(value:after)")

    def column_values(self) -> dict:
        """{column: its SQL expression from an event}, column_exprs without the alias, in order."""
        return {c: e.removesuffix(f" AS {quote(c)}") for c, e in zip(self.columns, self.column_exprs())}

    ROW = "value:after"   # the event's row, the same expression for every table of the transport

    def row_sql(self) -> str:
        """The event's row as a VARIANT (one expression for every table of this log's transport)."""
        return self.ROW

    def stored_key_values(self, col: str = "k") -> dict:
        """{key column: its SQL expression} over a stored key (the event's key::STRING kept in a column `col`, as a
        shared group keeps it): typed as column_values types it, so a snapshot's row can be matched to its changes."""
        return {c: debezium.typed(f"parse_json({col}):{c}", self.columns[c], self.kinds.get(c), self.precision.get(c),
                                  binhex=self.binhex) for c in self.keys}

    def stored_values(self, col: str = "data") -> dict:
        """{column: its SQL expression} over a stored row (row_sql's value kept in a column `col`): the same typing as
        column_values, read from that column."""
        out = {}
        for c, t in self.columns.items():
            e = self.exprs.get(c)
            out[c] = (e.removesuffix(f" AS {quote(c)}").replace(self.ROW + ":", col + ":").replace(self.ROW + ".", col + ":").replace(self.ROW, col)
                      if e else debezium.typed(f"{col}:{quote(c)}", t, self.kinds.get(c), self.precision.get(c), binhex=self.binhex))
        return out

    def position_sql(self, p: Position | None) -> str | None:
        """A position as a SQL literal of this source's kind (None: None)."""
        return self._kind(p)

    def starts(self, after) -> list:
        """[(destination, position)] a read after `after` starts each of its destinations from."""
        return [(self.destination, None if isinstance(after, dict) else after)]

    def _from(self, after, to) -> str:
        """The table a read after `after` up to `to` takes: the log, or its round slice when that holds the read's
        events (read_from); a keyless table's always the log (the slice keeps one copy of an event the log holds twice,
        which a keyless table's rows would count), and so is any other kind of log's (its own events and positions)."""
        if self.by_version:
            return self._feed(after, to)
        return read_table([self], after, to)

    def _feed(self, after, to) -> str:
        """The change data feed's inserts of this log in (after, to] (commit versions; no after: from version 0, the
        feed's start; no to: the latest): the log is append-only, so its inserts are its events."""
        lo, hi = self._kind(after), self._kind(to)
        if hi is None:   # an open end: the latest commit isn't known here (round_position gives the round's)
            raise ValueError(f"{self.destination}: an open end on the version bound: give the round's position")
        if lo is not None and int(hi) <= int(lo):   # nothing after `after` up to `to`: the feed's columns, no rows
            return (f"(SELECT *, CAST(NULL AS BIGINT) AS _commit_version, CAST(NULL AS STRING) AS _change_type "
                    f"FROM {self.fq} WHERE false)")
        raw = self.fq.replace("'", "''")
        start = 0 if lo is None else int(lo) + 1
        end = f", {int(hi)}"
        # an update_postimage: a row updated in place (a key backfilled by land.backfill_keys) is an event too, as its
        # seq-based read reads it; the seen side table keeps it from applying twice
        return (f"(SELECT * FROM table_changes('{raw}', {start}{end}) "
                "WHERE _change_type IN ('insert', 'update_postimage'))")

    def _cols(self) -> str:
        return ", ".join(self.column_exprs())

    def snapshot_sql(self, at: Position | None = None) -> str:
        """The table as of `at` (None: the latest) from the log's changes alone (a log that starts with the table:
        each key's last change, deletes dropped). The log carries changes only: a snapshot is a table of its own, and
        silver combines the two (lfc-log-silver combine)."""
        return log_snapshot_sql(self, at)

    def _where(self, after: Position | None, to: Position | None) -> str:
        if self.by_version:   # the bounds are the feed's (_feed); the destination and the event rows are this table's
            return " AND ".join([f"destination = '{self.destination}'", EVENT])
        seq = SEQUENCES[self.seq]
        lo, hi = self._kind(after), self._kind(to)
        return " AND ".join([f"destination = '{self.destination}'", EVENT] + ([f"{seq} > {lo}"] if lo is not None else [])
                            + ([f"{seq} <= {hi}"] if hi is not None else []))

    def inserts_sql(self, after: Position | None, to: Position | None) -> str:
        """Its inserts (operation create) after `after` up to `to`: a keyless table's rows (append-only), whose updates
        and deletes can't name a row. _seq as changes_sql's; _event: a hash of what names the event (its row and its
        source or cursor block, not the processing times a replay may change), so a replayed event counts once and
        another event with the same row at the same position counts too. A source whose positions are when its producer
        sent each event (replays_ns > 0: CockroachDB's ts_ns, no source block) gets a restart's replays under new
        positions within that many: an insert whose event came earlier within that window (in these events or the
        log's just before `after`) is a replay and is left out, as lfc_log_silver history.unreplayed does for a keyed
        table; a real insert of the same row within the window is taken for a replay too."""
        if self.by_version:
            raise ValueError(f"{self.destination}: a keyless table isn't on the version bound yet")
        seq = SEQUENCES[self.seq]
        event = ("xxhash64(to_json(value:after), to_json(value:source), to_json(value:cursor), to_json(value:data)) "
                 "AS _event")
        w = int(self.replays_ns or 0)
        if not w:
            return (f"SELECT {self._cols()}, named_struct('v', {seq}, 'o', 1) AS {SEQ}, {event} FROM {self.fq} "
                    f"WHERE {self._where(after, to)} AND operation = 'create'")
        lo, hi = self._kind(after), self._kind(to)
        ctx = " AND ".join([f"destination = '{self.destination}'", EVENT, "operation = 'create'"]
                           + ([f"{seq} > {lo} - {w}"] if lo is not None else [])
                           + ([f"{seq} <= {hi}"] if hi is not None else []))
        prior = ("max(_v) OVER (PARTITION BY _event ORDER BY _v ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) "
                 "AS _pv")
        keep = ([f"_v > {lo}"] if lo is not None else []) + [f"NOT (_pv IS NOT NULL AND _pv < _v AND _pv >= _v - {w})"]
        cols = ", ".join(quote(c) for c in self.columns)
        return (f"SELECT {cols}, named_struct('v', _v, 'o', 1) AS {SEQ}, _event FROM (SELECT *, {prior} FROM "
                f"(SELECT {self._cols()}, {seq} AS _v, {event} FROM {self.fq} WHERE {ctx})) WHERE {' AND '.join(keep)}")

    def _before_cols(self) -> str:
        """Each column from the event's row before the change (value:before), typed as column_exprs types value:after;
        a column the row before has as unavailable (debezium.UNAVAILABLE: SQL Server's large-object column the update
        didn't change) is the row after's."""
        out = []
        for c, e in zip(self.columns, self.column_exprs()):
            b, a = f"value:before:{c}", f"{self.ROW}:{c}"
            fill = f"IF(CAST({b} AS STRING) = '{debezium.UNAVAILABLE}', {a}, {b})"   # any VARIANT casts to STRING
            out.append(re.sub(re.escape(b) + r"(?![\w$])", lambda m, f=fill: f, e.replace(self.ROW, "value:before")))
        return ", ".join(out)

    def rows_sql(self, after: Position | None, to: Position | None) -> str:
        """A keyless table's events after `after` up to `to` as changes of whole rows (lfc_change_source.by_row): an
        insert's row upserted, a delete's row before it deleted, an update both, the delete first at its position (a
        no-op update leaves its row); an event with no row after (a truncate) upserts nothing. Needs before images (`before`): without one an update or delete can't name its
        row, so none is given for it. changes_sql's columns."""
        seq = SEQUENCES[self.seq]
        where = self._where(after, to)
        return (f"SELECT {self._cols()}, '{UPSERT}' AS {OP}, named_struct('v', {seq}, 'o', 1) AS {SEQ} FROM {self._from(after, to)} "
                f"WHERE {where} AND operation <> 'delete' AND {self.ROW} IS NOT NULL AND NOT is_variant_null({self.ROW}) "
                f"UNION ALL SELECT {self._before_cols()}, '{DELETE}' AS {OP}, "
                f"named_struct('v', {seq}, 'o', 0) AS {SEQ} FROM {self._from(after, to)} WHERE {where} AND operation <> 'create' AND "
                "value:before IS NOT NULL AND NOT is_variant_null(value:before)")

    def before_sql(self, after: Position | None, to: Position | None) -> str:
        """Each key's first event after `after` up to `to`, with the row before it (value:before, typed as the
        columns are from value:after) and _was: 1 the key had that row at `after`, 0 it had none (a create), NULL not
        known (no before image). A replay snapshot read after `after` holds a key changed since at its later value;
        this is its row at `after`."""
        seq = SEQUENCES[self.seq]
        cols = self._before_cols()
        keys = ", ".join(quote(k) for k in self.keys)
        was = ("CASE WHEN operation = 'create' THEN 0 WHEN value:before IS NOT NULL AND NOT "
               "is_variant_null(value:before) THEN 1 END")
        return (f"SELECT * EXCEPT (_n, _s, _o) FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY _s, _o)"
                f" AS _n FROM (SELECT {cols}, {was} AS _was, {seq} AS _s, CASE operation WHEN 'delete' THEN 0 ELSE 1 "
                f"END AS _o FROM {self._from(after, to)} WHERE {self._where(after, to)})) WHERE _n = 1")

    def changes_sql(self, after: Position | None, to: Position | None) -> str:
        """Its events after `after` up to `to` (None: from the start, to the latest); _seq: the source's order, then
        a delete before an insert at one position. Any event but a delete is an upsert."""
        seq = SEQUENCES[self.seq]
        where = [self._where(after, to)]
        delete_op = "'delete'"   # the source's operation literal (lower case)
        return (f"SELECT {self._cols()}, CASE operation WHEN {delete_op} THEN '{DELETE}' ELSE '{UPSERT}' END AS {OP}, "
                f"{order_sql(seq, 'operation', delete_op)} "
                f"FROM {self._from(after, to)} WHERE {' AND '.join(where)}")

    def watermark(self, session, kind: str | None = None) -> Position | None:
        """The position every event of this table has landed up to: its newest event's (the log is append-only and its
        producer lands them in source order), with `producer` the smallest of each producer's newest (complete_sql),
        or for a kind with RESOLVED the newest resolved position landed for it (later events can still arrive below
        the newest event's: a changefeed's files from several nodes); None with no event for it yet."""
        v = max(landed_positions(session, self.fq, self.seq, self.producer, [self.destination]).values(), default=None)
        return Position(self.seq, str(v)) if v is not None else None

    def stats(self, session, after: Position | None) -> Stats:
        lo = self._kind(after)
        if self.by_version:   # the feed's inserts after the version up to the newest (_feed), not the log's seq cut
            newest = log_version(session, self.fq)
            if newest is None:
                return Stats(0, None, None, 0)
            src, cut = self._feed(after, Position(VERSION_KIND, str(newest))), ""
        else:
            src, cut = self.fq, (f" AND {SEQUENCES[self.seq]} > {lo}" if lo is not None else "")
        # keyless: each distinct row an event leaves (a delete's: the row before it); an update's row before isn't counted
        what = ("to_json(key)" if self.keys else
                f"to_json(CASE WHEN operation = 'delete' THEN value:before ELSE {self.ROW} END)")
        rows = session.sql(f"SELECT count(*), count(DISTINCT {what}) FROM {src} "
                           f"WHERE destination = '{self.destination}' AND {EVENT}{cut}").collect()
        return Stats(int(rows[0][0]), None, None, int(rows[0][1] or 0) if len(rows[0]) > 1 else None)


SLICED = {CdcLog}   # the kinds of log read through a round slice (GroupLog adds itself)


def build(session, schema: str, snapshot: list, steps: list, columns: list[str], keys: list[str]):
    """The conformance scenario as a change log: the snapshot as a Delta table (the rows as of T), then each step's
    events, one source position a step (ts_ns: 1000 a step), as Debezium writes them (key and value as VARIANT)."""
    cat, sch = schema.split(".", 1)
    log = f"{quote(cat)}.{quote(sch)}.{quote('lfc_change_source_cdc_log')}"
    snap = f"{quote(cat)}.{quote(sch)}.{quote('lfc_change_source_cdc_snapshot')}"
    k, v = columns
    session.sql(f"CREATE OR REPLACE TABLE {snap} ({quote(k)} INT, {quote(v)} STRING)")
    session.sql(f"INSERT INTO {snap} VALUES " + ", ".join(f"({a}, '{b}')" for a, b in snapshot))
    session.sql(f"CREATE OR REPLACE TABLE {log} (destination STRING, operation STRING, key VARIANT, value VARIANT)")
    dest = "conformance.public.t"
    rows = []
    for n, step in enumerate(steps, start=1):
        for op, key, val in step:
            after = "null" if op == "delete" else f'{{"{k}": {key}, "{v}": "{val}"}}'
            operation = {"insert": "create", "update": "update", "delete": "delete"}[op]
            rows.append(f"('{dest}', '{operation}', parse_json('{{\"{k}\": {key}}}'), "
                        f"parse_json('{{\"after\": {after}, \"ts_ns\": {n * 1000}}}'))")
    session.sql(f"INSERT INTO {log} VALUES " + ", ".join(rows))
    src = CdcLog("conformance", log, "t", dest, list(keys), {k: "INT", v: "STRING"}, seq="ts_ns")
    return src, [Position("ts_ns", str(n * 1000)) for n in range(len(steps) + 1)], f"SELECT * FROM {snap}"

