"""history on the version bound (history.py, silver.Table): a gateway round reads its log by commit version, and its
history keeps each key's versions in the source's own order (the gateway cursor). Checked on a local Spark against the
sequence path: the same events, in cursor order, give the same history as the bound's rounds, however the files
interleave across tables and versions (B13); a replay landed at a later version adds no version; a delete closes the
version; a key changed twice in one round gives two versions in order; a snapshot's cursor is the floor on every read.
MERGE (Delta) is emulated: the rows of its USING query are applied in Python, as MERGE applies them (matched: its end
set; not matched: inserted). Skipped without pyspark and Java.

    python3 -m unittest skills/lfc-log-silver/tests/test_history_bound.py
"""
import os
import sys
import unittest
from dataclasses import dataclass
from typing import Optional

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-change-source", "scripts"))
sys.path.insert(0, HERE)
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import history, silver  # noqa: E402
from test_history_replays import spark  # noqa: E402  (a local session, or None without pyspark and Java)

DEST = "db.public.a"
OTHER = "db.public.b"
MEMBERS = {"_m1": "db.m1.a", "_m2": "db.m2.a"}   # a table group of two members (N=2), one table of each source


def cur(n: int) -> str:
    """A gateway cursor of the gateway's fixed width (text compares as its number)."""
    return f"00000000/{n:08X}-{0:019x}"


@dataclass
class Src:
    """A change source over the log's events (ver, cur, dest, op, id, v): by_version reads the log by commit version
    (the bound); else by cursor (the sequence path). members: a table group (_source, then its keys)."""
    bound: bool
    grp: Optional[dict] = None

    def __post_init__(self):
        if self.grp:   # a table group's members (hasattr: silver reads a group by its members, a table has none)
            self.members = self.grp
        self.seq = "gateway_cursor"
        self.replays_ns = 0
        self.before = False
        self.by_version = self.bound
        self.late = 0
        self.fq = "log"
        self.destination = DEST
        self.table = "a"
        self.keys = ["_source", "id"] if self.grp else ["id"]
        self.columns = {"_source": "STRING", "id": "INT", "v": "STRING"} if self.grp else {"id": "INT", "v": "STRING"}
        self.dests = list(self.grp.values()) if self.grp else [DEST]

    def _src_expr(self) -> str:
        if not self.grp:
            return ""
        whens = " ".join(f"WHEN '{d}' THEN '{s}'" for s, d in self.grp.items())
        return f"CASE dest {whens} END AS _source, "

    def _rows(self, after, to) -> str:
        """The log's rows of this source's destinations after `after` up to `to` (positions: None or Position)."""
        dests = ", ".join(f"'{d}'" for d in self.dests)
        if self.bound:
            w = [f"dest IN ({dests})"]
            if after is not None:
                w.append(f"ver > {int(after.value)}")
            if to is not None:
                w.append(f"ver <= {int(to.value)}")
        else:
            w = [f"dest IN ({dests})"]
            if after is not None:
                w.append(f"cur > '{after.value}'")
            if to is not None:
                w.append(f"cur <= '{to.value}'")
        return " AND ".join(w)

    def changes_sql(self, after, to) -> str:
        cols = (", ".join(f"{c}" for c in self.columns if c != "_source"))
        return (f"SELECT {self._src_expr()}{cols}, CASE op WHEN 'delete' THEN 'delete' ELSE 'upsert' END AS _op, "
                "named_struct('v', cur, 'o', CASE op WHEN 'delete' THEN 0 ELSE 1 END) AS _seq "
                f"FROM log WHERE {self._rows(after, to)}")

    def position_sql(self, p):
        return None if p is None else f"'{p.value}'"


@dataclass
class T:
    """A history's table (silver.Table's fields history reads)."""
    src: Src
    snapshot_table: object = None
    position: object = None
    snapshot_from: str = "snap"


def lit(v) -> str:
    """A Python value as a SQL literal (None: NULL, an int as is, text quoted)."""
    return "NULL" if v is None else str(v) if isinstance(v, int) else repr(v)


def vpos(v: int) -> Position:
    return Position("log_version", str(v))


def cpos(n: int) -> Position:
    return Position("gateway_cursor", cur(n))


class Bound(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = spark()
        if cls.s is None:
            raise unittest.SkipTest("pyspark and Java")

    def log(self, events):
        """The log as a temp view: events (ver, cursor, dest, op, id, v), one row each."""
        vals = ", ".join(f"({v}, '{cur(c)}', '{d}', '{o}', {i}, {'NULL' if val is None else repr(val)})"
                         for v, c, d, o, i, val in events)
        self.s.sql(f"CREATE OR REPLACE TEMP VIEW log AS SELECT * FROM VALUES {vals} AS t(ver, cur, dest, op, id, v)")

    def snap(self, rows, members=False):
        """A snapshot as a temp view: (_source, id, v) for a group, else (id, v); rows of (source or None, id, v)."""
        if members:
            vals = ", ".join(f"('{s}', {i}, '{v}')" for s, i, v in rows)
            self.s.sql(f"CREATE OR REPLACE TEMP VIEW snap AS SELECT * FROM VALUES {vals} AS t(_source, id, v)")
        else:
            vals = ", ".join(f"({i}, '{v}')" for _, i, v in rows)
            self.s.sql(f"CREATE OR REPLACE TEMP VIEW snap AS SELECT * FROM VALUES {vals} AS t(id, v)")

    def build(self, t, target, to):
        """history.build_sql as a temp view (a plain table: the Delta table's CREATE is the same SELECT)."""
        sql = history.build_sql(t, target, to)
        self.s.sql(sql.replace("CREATE OR REPLACE TABLE", "CREATE OR REPLACE TEMP VIEW", 1))
        return self.versions(target)

    def versions(self, target):
        """Rows (keys..., v, __START_AT, __END_AT) of a history, as a list of tuples sorted by key and start."""
        rows = self.s.sql(f"SELECT * FROM {target}").collect()
        return [tuple(r) for r in rows]

    def merge(self, t, target, after, to, state):
        """history.merge_sql emulated: its USING rows applied to state (the history's rows as dicts): a row matched on its
        key and start gets its end; one not matched is inserted. Returns the new state."""
        sql = history.merge_sql(t, target, after, to)
        if isinstance(sql, list):   # split ENDS form: not used here
            raise AssertionError("split history not under test")
        using = sql.split(" USING (", 1)[1].rsplit(") s ON", 1)[0]
        rows = [r.asDict() for r in self.s.sql(using).collect()]
        keys = list(t.src.keys)
        for d in rows:
            hit = [h for h in state if all(h[k] == d[k] for k in keys) and h["__START_AT"] == d["p"]]
            if hit:
                hit[0]["__END_AT"] = d["e"]
            else:
                state.append({**{c: d[c] for c in t.src.columns}, "__START_AT": d["p"], "__END_AT": d["e"]})
        # the target as MERGE left it: the next round's reads (history's latest point per key) see it
        names = list(t.src.columns) + ["__START_AT", "__END_AT"]   # SQL VALUES: no Python worker (as the other tests)
        vals = ", ".join("(" + ", ".join(lit(h[c]) for c in names) + ")" for h in state)
        self.s.sql(f"CREATE OR REPLACE TEMP VIEW {target} AS SELECT * FROM VALUES {vals} AS t({', '.join(names)})")
        return state

    def as_state(self, rows, t) -> list:
        cols = list(t.src.columns)
        return [{**{c: r[i] for i, c in enumerate(cols)}, "__START_AT": r[len(cols)], "__END_AT": r[len(cols) + 1]}
                for r in rows]

    def norm(self, state, t) -> set:
        keys = list(t.src.columns)
        return {tuple(h[c] for c in keys) + (h["__START_AT"], h["__END_AT"]) for h in state}


class BoundVersusSequence(Bound):
    """B13's shape: one table's changes interleaved with another's across two commits, and its keys' changes land in
    order across files: the bound's history equals the sequence path's over the same events in cursor order."""

    EVENTS = [  # (version, cursor, dest, op, id, v): A id1 and B id9 in v1; A id2 lands in v2 with a lower cursor than B's
        (1, 10, DEST, "upsert", 1, "a1"), (1, 11, OTHER, "upsert", 9, "b1"),
        (2, 12, DEST, "upsert", 2, "x"), (2, 13, DEST, "upsert", 1, "a2"), (2, 14, OTHER, "delete", 9, None),
        (3, 15, DEST, "delete", 1, None), (3, 16, DEST, "upsert", 1, "a3"), (3, 17, DEST, "upsert", 2, "x2")]

    def sequence_history(self):
        """The same events in cursor order (one round, the sequence path)."""
        self.log([(1, c, d, o, i, v) for _, c, d, o, i, v in self.EVENTS])
        t = T(Src(bound=False), position=None)
        return self.build(t, "seq_h", cpos(100))

    def test_interleaved_rounds_match_the_sequence_path(self):
        want = self.sequence_history()
        self.log(self.EVENTS)
        t = T(Src(bound=True))
        state = self.as_state(self.build(t, "bound_h", vpos(1)), t)   # round 1: the log to v1
        state = self.merge(t, "bound_h", vpos(1), vpos(2), state)       # round 2: v1 to v2 (a2 lands after b1)
        state = self.merge(t, "bound_h", vpos(2), vpos(3), state)       # round 3
        self.assertEqual(self.norm(state, t), self.norm(self.as_state(want, t), t))

    def test_the_bound_round_in_one_window_matches_too(self):
        want = self.sequence_history()
        self.log(self.EVENTS)
        t = T(Src(bound=True))
        state = self.as_state(self.build(t, "bound_all", vpos(3)), t)   # one build over every version
        self.assertEqual(self.norm(state, t), self.norm(self.as_state(want, t), t))


class Replays(Bound):
    """A change landed again at a later version with its old cursor (a later file's copy) adds no version; an
    equal-cursor copy is one change."""

    def test_an_older_cursor_landed_later_is_no_version(self):
        # a's version is closed by b and c: a copy of a's cursor 10 landing at v4 would end a at c's start (MERGE matches
        # its start and sets its end), so it is dropped by its key's newest cursor, not by the merge
        self.log([(1, 10, DEST, "upsert", 1, "a"), (2, 20, DEST, "upsert", 1, "b"),
                  (3, 30, DEST, "upsert", 1, "c"), (4, 10, DEST, "upsert", 1, "a")])
        t = T(Src(bound=True))
        state = self.as_state(self.build(t, "rep_h", vpos(1)), t)
        state = self.merge(t, "rep_h", vpos(1), vpos(2), state)
        state = self.merge(t, "rep_h", vpos(2), vpos(3), state)
        state = self.merge(t, "rep_h", vpos(3), vpos(4), state)
        self.assertEqual(self.norm(state, t), {(1, "a", cur(10), cur(20)), (1, "b", cur(20), cur(30)),
                                               (1, "c", cur(30), None)})

    def test_an_equal_cursor_copy_is_one_change(self):
        self.log([(1, 10, DEST, "upsert", 1, "a"), (2, 20, DEST, "upsert", 1, "b"),
                  (3, 20, DEST, "upsert", 1, "b")])   # the copy of the update at v3
        t = T(Src(bound=True))
        state = self.as_state(self.build(t, "rep2_h", vpos(1)), t)
        state = self.merge(t, "rep2_h", vpos(1), vpos(2), state)
        state = self.merge(t, "rep2_h", vpos(2), vpos(3), state)
        self.assertEqual(self.norm(state, t), {(1, "a", cur(10), cur(20)), (1, "b", cur(20), None)})


class Deletes(Bound):
    def test_a_delete_closes_the_version_and_a_later_insert_opens_one(self):
        self.log([(1, 10, DEST, "upsert", 1, "a"), (2, 12, DEST, "delete", 1, None), (3, 14, DEST, "upsert", 1, "b")])
        t = T(Src(bound=True))
        state = self.as_state(self.build(t, "del_h", vpos(1)), t)
        state = self.merge(t, "del_h", vpos(1), vpos(2), state)
        state = self.merge(t, "del_h", vpos(2), vpos(3), state)
        self.assertEqual(self.norm(state, t), {(1, "a", cur(10), cur(12)), (1, "b", cur(14), None)})


class SameRound(Bound):
    def test_a_key_changed_twice_in_one_round_gives_two_versions_in_source_order(self):
        # the two updates are in the same commit, the later one first in the file: source order, not file order
        self.log([(1, 10, DEST, "upsert", 1, "a"), (2, 13, DEST, "upsert", 1, "c"), (2, 12, DEST, "upsert", 1, "b")])
        t = T(Src(bound=True))
        state = self.as_state(self.build(t, "twice_h", vpos(1)), t)
        state = self.merge(t, "twice_h", vpos(1), vpos(2), state)
        self.assertEqual(self.norm(state, t), {(1, "a", cur(10), cur(12)), (1, "b", cur(12), cur(13)),
                                               (1, "c", cur(13), None)})


class Snapshot(Bound):
    def test_the_snapshot_cursor_is_the_floor_on_every_read(self):
        # the snapshot is taken at cursor 100 (key 1 is 'A' there). Cursor 90 is a change the snapshot already holds,
        # landing late at v5: it must not start a version; cursor 110 is the next change
        self.snap([(None, 1, "A")])
        self.log([(1, 50, DEST, "upsert", 1, "old"), (5, 90, DEST, "upsert", 1, "replay"),
                  (6, 110, DEST, "upsert", 1, "B"), (6, 120, DEST, "upsert", 2, "C")])
        t = T(Src(bound=True), snapshot_table="snap", position=cpos(100))
        state = self.as_state(self.build(t, "snap_h", vpos(4)), t)
        state = self.merge(t, "snap_h", vpos(4), vpos(5), state)
        state = self.merge(t, "snap_h", vpos(5), vpos(6), state)
        self.assertEqual(self.norm(state, t), {(1, "A", cur(100), cur(110)), (1, "B", cur(110), None),
                                               (2, "C", cur(120), None)})

    def test_a_key_created_and_deleted_before_the_snapshot_gets_no_version_from_its_replay(self):
        self.snap([(None, 1, "A")])
        self.log([(3, 50, DEST, "upsert", 7, "gone"), (3, 60, DEST, "delete", 7, None),
                  (5, 55, DEST, "upsert", 7, "replayed")])   # key 7: created and deleted before cursor 100
        t = T(Src(bound=True), snapshot_table="snap", position=cpos(100))
        state = self.as_state(self.build(t, "snap2_h", vpos(4)), t)
        state = self.merge(t, "snap2_h", vpos(4), vpos(5), state)
        self.assertEqual(self.norm(state, t), {(1, "A", cur(100), None)})


class Group(Bound):
    """A table group of two members (N=2) on the bound: their rows interleave across versions; each member's history is
    the sequence path's, keyed by _source."""

    EVENTS = [(1, 10, "db.m1.a", "upsert", 1, "p"), (1, 11, "db.m2.a", "upsert", 1, "q"),
              (2, 13, "db.m1.a", "upsert", 1, "p2"), (2, 12, "db.m2.a", "upsert", 2, "r"),
              (3, 14, "db.m2.a", "delete", 1, None), (3, 15, "db.m1.a", "delete", 1, None)]

    def test_two_members_interleaved_match_the_sequence_path_per_member(self):
        self.log([(1, c, d, o, i, v) for _, c, d, o, i, v in self.EVENTS])
        t_seq = T(Src(bound=False, grp=MEMBERS))
        want = self.as_state(self.build(t_seq, "grp_seq", cpos(100)), t_seq)
        self.log(self.EVENTS)
        t = T(Src(bound=True, grp=MEMBERS))
        state = self.as_state(self.build(t, "grp_bound", vpos(1)), t)
        state = self.merge(t, "grp_bound", vpos(1), vpos(2), state)
        state = self.merge(t, "grp_bound", vpos(2), vpos(3), state)
        self.assertEqual(self.norm(state, t), self.norm(want, t))


class GroupSnapshot(Bound):
    """A table group's snapshot (both members, taken at cursor 100) on the bound: each member's floor is its snapshot's
    cursor, so a member's changes at or below it (a late copy) start no version, and the other member's above it do."""

    def test_each_members_floor_holds_on_every_read(self):
        self.snap([("_m1", 1, "x1"), ("_m2", 1, "y1")], members=True)
        self.s.sql("CREATE OR REPLACE TEMP VIEW snap_g AS SELECT * FROM snap")
        self.log([(1, 50, "db.m1.a", "upsert", 1, "old"), (2, 90, "db.m2.a", "upsert", 1, "late"),
                  (3, 110, "db.m1.a", "upsert", 1, "x2"), (3, 120, "db.m2.a", "upsert", 1, "y2")])
        t = T(Src(bound=True, grp=MEMBERS), snapshot_table={"_m1": "snap_g", "_m2": "snap_g"}, position=cpos(100),
              snapshot_from="snap_g")
        state = self.as_state(self.build(t, "gsnap_h", vpos(1)), t)
        state = self.merge(t, "gsnap_h", vpos(1), vpos(2), state)
        state = self.merge(t, "gsnap_h", vpos(2), vpos(3), state)
        self.assertEqual(self.norm(state, t), {("_m1", 1, "x1", cur(100), cur(110)), ("_m1", 1, "x2", cur(110), None),
                                               ("_m2", 1, "y1", cur(100), cur(120)), ("_m2", 1, "y2", cur(120), None)})


class NoLookback(unittest.TestCase):
    """The version bound reads a history from its kept version, never a version back: a keyed bound source is late (silver.
    late_of), and its history's read and MERGE still start where the round's kept position is."""

    def test_the_bound_history_reads_from_its_kept_version(self):
        t = T(Src(bound=True))
        self.assertTrue(silver.late_of(t.src))   # the bound's late_of is 1 (the table's own MERGE re-reads one version)
        self.assertEqual(history.reads_after(t, vpos(5)), vpos(5))
        sql = history.merge_sql(t, "h_nolb", vpos(5), vpos(6))
        self.assertNotIn("__END_AT >", sql)   # no lookback filter over the versions


class Refusals(unittest.TestCase):
    """history is kept on the bound for a merge or shared table: silver.Table accepts it; the other methods stay refused."""

    def test_history_on_the_bound_is_accepted_for_merge_and_shared(self):
        for method in ("merge", "shared"):
            t = silver.Table(Src(bound=True), method, history=True)
            self.assertTrue(t.history)

    def test_other_methods_on_the_bound_stay_refused(self):
        with self.assertRaisesRegex(ValueError, "its own MERGE"):
            silver.Table(Src(bound=True), "append")


if __name__ == "__main__":
    unittest.main()
