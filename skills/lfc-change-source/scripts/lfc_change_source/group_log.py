"""group_log: a table group's change source (GroupLog). It reads every member's events in one scan of the change log
they share, each member from its own position, with _source (the member's destination prefix) first among its
columns and keys. Silver and history take it as they take a CdcLog (lfc_log_silver). A position given to it is either
one Position (every member at it) or member positions, {_source: Position or None}.

    from lfc_change_source.cdc_log import CdcLog
    from lfc_change_source.group_log import GroupLog
    g = GroupLog.of({"p1.db.s1": CdcLog("p1.db.s1", log, "t", "p1.db.s1.t", ["id"], cols, seq="lsn"),
                     "p2.db.s2": CdcLog("p2.db.s2", log, "t", "p2.db.s2.t", ["id"], cols, seq="lsn")})
    g.changes_sql({"p1.db.s1": Position("lsn", "5"), "p2.db.s2": None}, {"p1.db.s1": to1, "p2.db.s2": to2})
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field

from .cdc_log import EVENT, SEQUENCES, SLICED, TEXT, CdcLog, landed_positions, log_version
from .contract import Position, Stats, quote

SOURCE = "_source"   # the member a row is of: its destination's prefix (the n:1 views' _source)
# how a CdcLog reads its rows, keys and ranges: a member class overriding one is read another way (GatewayLog)
READS = ("ROW", "row_sql", "column_exprs", "stored_values", "stored_key_values", "changes_sql", "_where", "_kind")


def member_at(p, source: str):
    """A member's position from a position: member positions' own (None: none), else the one every member is at."""
    return p.get(source) if isinstance(p, dict) else p


def kind_of(p) -> str | None:
    """A position's kind: the Position's, or member positions' (one kind for every member); None: no position."""
    if isinstance(p, dict):
        kinds = {q.kind for q in p.values() if q is not None}
        if len(kinds) > 1:
            raise ValueError(f"member positions of several kinds: {sorted(kinds)}")
        return next(iter(kinds), None)
    return p.kind if p is not None else None


def shifted(p, by: int):
    """A position `by` later (earlier when negative), an integer kind's; each member's for member positions."""
    if isinstance(p, dict):
        return {s: shifted(q, by) for s, q in p.items()}
    return Position(p.kind, str(int(p.value) + by)) if p is not None else None


def position_text(p) -> str | None:
    """A position as _log_silver.position keeps it: a Position's value, or member positions as one JSON object
    ({_source: value or null}, keys sorted)."""
    if isinstance(p, dict):
        return json.dumps({s: (q.value if q is not None else None) for s, q in p.items()}, sort_keys=True)
    return p.value if p is not None else None


def position_from(kind: str, text: str | None):
    """position_text's reverse: member positions from a JSON object, else a Position (None: none kept)."""
    if text is None:
        return None
    if text.startswith("{"):
        return {s: Position(kind, v) if v is not None else None for s, v in json.loads(text).items()}
    return Position(kind, text)


@dataclass(repr=False, eq=False)   # a dataclass's repr and == read every field, destination's too
class GroupLog(CdcLog):
    """A table group's members on one change log: columns {_source: STRING, then the members' columns}, keys
    [_source, then the table's key]. members: {_source: destination}. Made with of()."""
    members: dict = field(default_factory=dict)
    parts: dict = field(default_factory=dict)   # {_source: the member's own CdcLog}: its columns and defaults (drift_sql)
    # a one-member group made for a per-member table (the bound's layout for a keyed table kept per member): its view
    # is the member's table, without _source. Trade-off: the silver table is a view over the group's table, so a reader
    # that streams or reads the change data feed of the silver table itself sees the group's table instead.
    own_view: bool = False

    def __repr__(self) -> str:
        return f"GroupLog({self.table!r}, {len(self.members)} members: {list(self.members)[:3]})"

    # a group has no one destination or source name: a caller reading them would read one member or none silently
    @property
    def destination(self):
        raise TypeError(f"{self.table}: a group change source has members, not one destination (use .destinations)")

    @destination.setter
    def destination(self, _value):
        pass

    @property
    def name(self):
        raise TypeError(f"{self.table}: a group change source has members, not one source (use .members)")

    @name.setter
    def name(self, _value):
        pass

    @property
    def destinations(self) -> list:
        return list(self.members.values())

    @classmethod
    def of(cls, members: dict) -> GroupLog:
        """The group of members ({_source: CdcLog}, one table of each source): one change log, position kind and
        transport, the same keys, a column's type the same in each that has it. Its columns are every member's, in
        the first member's order, then the others' new ones; a member lacking one reads it as its default (a
        member's default, the first given), else NULL."""
        if not members:
            raise ValueError("a group needs members")
        one = next(iter(members.values()))
        from .gateway_log import GatewayLog
        reads = {GatewayLog if isinstance(m, GatewayLog) else type(m) for m in members.values()}
        other = sorted({r.__name__ for r in reads if r is not GatewayLog
                        and any(getattr(r, a) is not getattr(CdcLog, a) for a in READS)})
        if other or len({r is GatewayLog for r in reads}) > 1:   # rows and keys stored another way, or two ways
            raise ValueError(f"{one.table}: a group's members are read alike, as a CdcLog reads or as a GatewayLog "
                             f"reads, not as {', '.join(sorted(r.__name__ for r in reads))}")
        make = GatewayGroupLog if GatewayLog in reads else cls   # a gateway's: rows by column id, keys as arrays
        same = ("fq", "seq", "binhex", "replays_ns", "before", "cast", "capture", "producer", "late")
        bad = [s for s, m in members.items()
               if any(getattr(m, a) != getattr(one, a) for a in same) or list(m.keys) != list(one.keys)
               or m.row_sql() != one.row_sql() or m.table.lower() != one.table.lower()]
        if bad:
            raise ValueError(f"{one.table}: every member needs the same table, change log, position kind, transport and "
                             f"keys: {bad[:5]}")
        if not one.keys:
            raise ValueError(f"{one.table}: a keyless table's group isn't supported (its rows are appended per source)")
        cols, merged = {}, {"precision": {}, "kinds": {}, "defaults": {}, "exprs": {}}
        for s, m in members.items():
            for c, t in m.columns.items():
                if cols.setdefault(c, t) != t:
                    raise ValueError(f"{one.table}.{c}: {cols[c]} in one member, {t} in {s}: type the members alike "
                                     "(their union schema)")
            for a, d in merged.items():
                # a gateway's members: each its own table id in its column ids, read relative to the event's (alike)
                own = getattr(m, "alike", None) if a == "exprs" and make is GatewayGroupLog else None
                for c, v in (own or getattr(m, a)).items():
                    if d.setdefault(c, v) != v and a != "defaults":   # a column read one way for every member
                        raise ValueError(f"{one.table}.{c}: its {a} is {d[c]!r} in one member, {v!r} in {s}: "
                                         "every member reads a column alike")
        if SOURCE in cols:
            raise ValueError(f"{one.table}: a column named {SOURCE} would be the group's own")
        return make(name="", fq=one.fq, table=one.table, destination="", keys=[SOURCE, *one.keys],
                   columns={SOURCE: "STRING", **cols}, seq=one.seq, shared=one.shared, binhex=one.binhex,
                   cast=one.cast, replays_ns=one.replays_ns, before=one.before, capture=one.capture,
                   producer=one.producer, late=one.late,
                   members={s: m.destination for s, m in members.items()}, parts=dict(members), **merged)

    def _cut(self) -> int | None:
        """How many characters end every member's destination after its _source ('.' and the table as the log
        spells it), when it's the same for all: _source is then the destination's text before them, one expression
        for any number of members. None: a member named otherwise."""
        ends = {len(d) - len(s) for s, d in self.members.items() if d.startswith(s + ".")}
        return ends.pop() if len(ends) == 1 and all(d.startswith(s + ".") for s, d in self.members.items()) else None

    def _by_member(self, p, key: str = "destination", none: str = "NULL") -> str | None:
        """Member positions as one constant map, looked up by `key` (destination, or _source with key=_source):
        `try_element_at(map(...), key)` (NULL, not an error, for an event of another destination before the IN list
        drops it). A planner folds a constant map once, where an OR or CASE a member is planned member by member
        (docs/design-n1-silver.md S9: 42 s to plan a history MERGE of 1,818 members, 3 s this way). A member with no
        position maps to `none`; None when no member has one. One Position for every member: its literal."""
        if not isinstance(p, dict):
            return self._lit(p)
        lits = {s: self._lit(member_at(p, s)) for s in self.members}
        if all(v is None for v in lits.values()):
            return None
        names = self.members if key == "destination" else {s: s for s in self.members}
        kv = ", ".join(f"'{names[s]}', {v if v is not None else none}" for s, v in lits.items())
        return f"try_element_at(map({kv}), {key})"

    def column_exprs(self) -> list[str]:
        """_source from each event's destination, then each column as a CdcLog types it."""
        n = self._cut()
        if n is not None:
            out = [f"substring(destination, 1, length(destination) - {n}) AS {quote(SOURCE)}"]
        else:
            case = " ".join(f"WHEN '{d}' THEN '{s}'" for s, d in self.members.items())
            out = [f"CASE destination {case} END AS {quote(SOURCE)}"]
        own = [c for c in self.columns if c != SOURCE]
        keys = [k for k in self.keys if k != SOURCE]
        from .cdc_log import column_sql
        return out + [self.exprs.get(c) or column_sql(c, self.columns[c], keys, self.precision.get(c), self.binhex,
                                                      self.kinds.get(c), self.cast, self.defaults.get(c))
                      for c in own]

    def stored_values(self, col: str = "data") -> dict:
        """CdcLog's typing of a stored row, without _source: a group's table keeps destination, its view names it."""
        return {c: e for c, e in super().stored_values(col).items() if c != SOURCE}

    def stored_key_values(self, col: str = "k") -> dict:
        """CdcLog's typing of a stored key, without _source (destination matches the member)."""
        return {c: e for c, e in super().stored_key_values(col).items() if c != SOURCE}

    def _lit(self, p: Position | None) -> str | None:
        """One member's position as a SQL literal (CdcLog._kind's check of its kind)."""
        return CdcLog._kind(self, p)

    def _kind(self, p) -> str | None:
        if isinstance(p, dict):
            raise TypeError(f"{self.table}: member positions take position_sql(), not one literal")
        return self._lit(p)

    def _version_of(self, p) -> int | None:
        """A member's position as a commit version; None when it has none: no position, or a sequence (a snapshot's,
        which has no version), so a read of the member starts from the log's first commit."""
        if p is None or p.kind != "log_version":
            return None
        return int(p.value)

    def _version_bounds(self, after, to):
        """On the version bound: the feed's (lo, hi) for the members: the lowest member's version after (None: any
        member has none), the newest member's version to. A member with no round position (nothing landed since its
        snapshot) is bounded by the others'; with none at all, the feed has no upper bound (None)."""
        lows = [self._version_of(member_at(after, s)) for s in self.members]
        highs = [v for v in (self._version_of(member_at(to, s)) for s in self.members) if v is not None]
        lo = None if any(v is None for v in lows) else Position("log_version", str(min(lows)))
        hi = Position("log_version", str(max(highs))) if highs else None
        return lo, hi

    def _from(self, after, to) -> str:
        if self.by_version:   # the feed from the lowest member's version (_where keeps each member past its own)
            lo, hi = self._version_bounds(after, to)
            if hi is None:   # no member has a commit up to the round (newest_by_round: the log holds only snapshot rows,
                # or none): nothing to read, as shared_changes_sql reads none. The feed's empty shape (not the log).
                return self._feed(Position("log_version", "0"), Position("log_version", "0"))
            return self._feed(lo, hi)
        return super()._from(after, to)

    def _where(self, after, to) -> str:
        """Each member's events after its own `after` up to its own `to` (member positions, or one Position for
        every member; None: from the start, to the latest): the members' destinations (an IN list: the log's files
        skipped by destination), each event's bounds looked up by its destination (_by_member). On the version bound
        the bounds are the feed's commit versions, each destination's after (its own version) looked up likewise."""
        if self.by_version:
            dests = ", ".join(f"'{d}'" for d in self.members.values())
            lows = {d: self._version_of(member_at(after, s)) for s, d in self.members.items()}
            lookup = ", ".join(f"'{d}', {v if v is not None else -1}" for d, v in lows.items())
            return (f"destination IN ({dests}) AND _commit_version > "
                    f"coalesce(try_element_at(map({lookup}), destination), -1) AND {EVENT}")
        seq = SEQUENCES[self.seq]
        dests = ", ".join(f"'{d}'" for d in self.members.values())
        out = [f"destination IN ({dests})"]
        for b, op in ((self._by_member(after), ">"), (self._by_member(to), "<=")):
            if b is not None:   # a member with none: no bound
                out.append(f"{seq} {op} {b}" if not isinstance(after if op == ">" else to, dict)
                           else f"({b} IS NULL OR {seq} {op} {b})")
        return " AND ".join(out) + f" AND {EVENT}"

    def starts(self, after) -> list:
        """[(destination, position)] each member's read after `after` starts from (member positions, or one Position
        for every member)."""
        return [(d, member_at(after, s)) for s, d in self.members.items()]

    def position_sql(self, p) -> str | None:
        """A position as SQL over a row with _source: a Position's literal, or member positions looked up by _source
        (_by_member; a member with none: before every change)."""
        if not isinstance(p, dict):
            return self._lit(p)
        none = "''" if self.seq in TEXT else "-1"
        return self._by_member(p, quote(SOURCE), none) or none

    def drift_sql(self, after, to) -> str:
        """CdcLog.drift_sql over every member in one scan, each event checked against its own member's columns and
        defaults (a column another member has is no drift: "missing" only where the member knows the column and has no
        default for it, "new" where the member doesn't know it), each from its own range. Without parts (a group not
        made by of()): every member against the group's columns."""
        if not self.parts:
            return super().drift_sql(after, to)
        from . import debezium
        own = [c for c in self.columns if c not in self.keys]

        def where(dests):   # every member: no condition
            return "" if len(dests) == len(self.members) else f"destination IN ({', '.join(repr(d) for d in dests)}) AND "
        items = []
        for c in own:
            v, t = f"value:after:{c}", self.columns[c]
            have = [m.destination for m in self.parts.values() if c in m.columns]
            items.append(f"IF({where(have)}{v} IS NOT NULL AND NOT is_variant_null({v}) AND "
                         f"{debezium.typed(v, t, self.kinds.get(c), self.precision.get(c), 'TRY_CAST', self.binhex)} "
                         f"IS NULL, named_struct('kind', 'type', 'col', '{c}'), NULL)")
            bare = [m.destination for m in self.parts.values() if c in m.columns and not m.defaults.get(c)]
            if bare:
                items.append(f"IF({where(bare)}{v} IS NULL, named_struct('kind', 'missing', 'col', '{c}'), NULL)")
        knows = {m.destination: ", ".join(f"'{c}'" for c in m.columns) for m in self.parts.values()}
        known = (f"array({next(iter(knows.values()))})" if len(set(knows.values())) == 1 else
                 "CASE destination " + " ".join(f"WHEN '{d}' THEN array({k})" for d, k in knows.items()) + " END")
        new = (f"transform(array_except(json_object_keys(to_json(value:after)), {known}), "
               "x -> named_struct('kind', 'new', 'col', x))")
        return self._drift_select(items, new, after, to)

    def inserts_sql(self, after, to) -> str:
        raise TypeError(f"{self.table}: a keyless table's group isn't supported")

    def watermark(self, session, kind: str | None = None) -> dict:
        """Member positions as CdcLog.watermark gives each (complete_sql: the newest event's, the smallest of each
        producer's newest with `producer`; for a kind with RESOLVED its newest resolved mark), one query; None for a
        member with none yet."""
        got = landed_positions(session, self.fq, self.seq, self.producer, list(self.members.values()))
        return {s: Position(self.seq, str(got[d])) if d in got else None for s, d in self.members.items()}

    def stats(self, session, after) -> Stats:
        if self.by_version:   # the feed's rows after the lowest member's version up to the newest commit, the group's own
            from .contract import Position
            newest = log_version(session, self.fq)
            if newest is None:
                return Stats(0, None, None, 0)
            lows = [self._version_of(member_at(after, s)) for s in self.members]
            low = None if any(v is None for v in lows) else min(lows)
            src = self._feed(Position("log_version", str(low)) if low is not None else None,
                             Position("log_version", str(newest)))
            dests = ", ".join(f"'{d}'" for d in self.members.values())
            rows = session.sql(f"SELECT count(*), count(DISTINCT destination, to_json(key)) FROM {src} "
                               f"WHERE destination IN ({dests}) AND {EVENT}").collect()
            return Stats(int(rows[0][0]), None, None, int(rows[0][1] or 0))
        rows = session.sql(f"SELECT count(*), count(DISTINCT destination, to_json(key)) FROM {self.fq} "
                           f"WHERE {self._where(after, None)}").collect()
        return Stats(int(rows[0][0]), None, None, int(rows[0][1] or 0) if len(rows[0]) > 1 else None)


SLICED.add(GroupLog)


@dataclass(repr=False, eq=False)
class GatewayGroupLog(GroupLog):
    """A table group of a gateway's members (GatewayLog: rows by column id under value:data, the key landed as an
    array of each key column's value as text, land.gateway_key_sql); a round slice holds its events as it holds its
    members' (SLICED). Made with GroupLog.of."""
    ROW = "value:data"

    def stored_key_values(self, col: str = "k") -> dict:
        """The members' stored key (a JSON array in key order, without _source), each column typed (NULL when it
        doesn't cast: GatewayLog.stored_key_values)."""
        own = [k for k in self.keys if k != SOURCE]
        return {c: f"try_variant_get(parse_json({col}), '$[{i}]', '{self.columns[c]}')" for i, c in enumerate(own)}


SLICED.add(GatewayGroupLog)


def staged_by_gateway(sources) -> bool:
    """Whether a round's change sources are all gateway-staged (a gateway's table, GatewayLog, or a table group of them,
    GatewayGroupLog): such a round is on the version bound. False for none, and for a source Debezium or another transport
    wrote (its round keeps the sequence path). A round that mixes the two is refused: one round, one position kind."""
    from .gateway_log import GatewayLog
    flags = {isinstance(s, (GatewayLog, GatewayGroupLog)) for s in sources}
    if len(flags) > 1:
        raise ValueError("a round mixes gateway-staged and other change sources: one round takes one route's changes")
    return flags == {True}
