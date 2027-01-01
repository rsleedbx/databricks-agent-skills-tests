"""round.apply_round: a plain table goes to the schema as one step; a table group is one GroupLog (with _source) in
the schema, unless a member is keyless or has foreign key ON DELETE edges, then each member is its own step in its
own schema with its foreign key actions. Offline: flowthrough.step is replaced by a recorder."""
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
for _s in ("lfc-log-silver", "lfc-change-source"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_log_silver import round as silver_round  # noqa: E402


def cdc(prefix, keys=("id",)):
    return CdcLog(prefix, "c.s.cdc_log", "a", f"{prefix}.a", list(keys), {"id": "INT", "v": "STRING"}, seq="lsn")


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, session, schema, srcs, to, pol, **kw):
        self.calls.append({"schema": schema, "srcs": srcs, "to": to, "kw": kw})
        return {"routes": {}, "moves": [], "auto_cdc": []}


class Rounds(unittest.TestCase):
    def run_round(self, tables, **kw):
        rec = Recorder()
        with mock.patch("lfc_log_silver.flowthrough.step", rec):
            out = silver_round.apply_round(mock.MagicMock(), "`c`.`silver`", tables, kw.pop("to", {}), object(), **kw)
        return out, rec.calls

    def test_a_plain_table_is_one_step_in_the_schema(self):
        out, calls = self.run_round({"a": cdc("p")}, to=Position("lsn", "9"))
        self.assertEqual([c["schema"] for c in calls], ["`c`.`silver`"])
        self.assertIsNotNone(out["plain"])
        self.assertIsNone(out["grouped"])

    def test_keyed_members_are_one_group_in_the_schema(self):
        members = {"a": {"db.t1": cdc("p1"), "db.t2": cdc("p2")}}
        out, calls = self.run_round(members, to={"db.t1": Position("lsn", "1"), "db.t2": Position("lsn", "2")})
        self.assertEqual([c["schema"] for c in calls], ["`c`.`silver`"])
        group = calls[0]["srcs"]["a"]
        self.assertEqual(sorted(group.members), ["db.t1", "db.t2"])   # _source = the member
        self.assertEqual(out["members"], {})

    def test_a_keyless_member_is_its_own_step_in_its_own_schema(self):
        members = {"a": {"db.t1": cdc("p1", keys=()), "db.t2": cdc("p2")}}
        schema_of = {"db.t1": "`c`.`silver_db_t1`", "db.t2": "`c`.`silver_db_t2`"}
        out, calls = self.run_round(members, to={"db.t1": Position("lsn", "1"), "db.t2": Position("lsn", "2")},
                                    schema_of=schema_of, policy_for=lambda tables, own: object())
        self.assertEqual(sorted(c["schema"] for c in calls), ["`c`.`silver_db_t1`", "`c`.`silver_db_t2`"])
        self.assertIsNone(out["grouped"])
        self.assertEqual(sorted(out["members"]), ["db.t1", "db.t2"])

    def test_a_member_with_foreign_key_edges_needs_its_own_schema_and_policy(self):
        members = {"a": {"db.t1": cdc("p1"), "db.t2": cdc("p2")}}
        edges = {"db.t1": {"a": [{"parent": "a", "on_delete": "CASCADE"}]}}   # the table splits: every member its own
        with self.assertRaises(ValueError) as e:
            self.run_round(members, to={"db.t1": Position("lsn", "1"), "db.t2": Position("lsn", "2")}, edges=edges,
                           policy_for=lambda t, o: object())
        self.assertIn("schema_of", str(e.exception))

    def test_a_member_with_no_position_is_skipped(self):
        members = {"a": {"db.t1": cdc("p1", keys=()), "db.t2": cdc("p2", keys=())}}
        out, calls = self.run_round(members, to={"db.t1": Position("lsn", "1")},
                                    schema_of={"db.t1": "`c`.`s_t1`", "db.t2": "`c`.`s_t2`"}, policy_for=lambda t, o: object())
        self.assertEqual([c["schema"] for c in calls], ["`c`.`s_t1`"])
        self.assertEqual(sorted(out["members"]), ["db.t1"])

    def test_edges_reach_only_the_tables_of_their_member_step(self):
        members = {"a": {"db.t1": cdc("p1"), "db.t2": cdc("p2")}, "b": {"db.t1": cdc("p1"), "db.t2": cdc("p2")}}
        seen = []

        def with_actions(sources, edges, snaps=None, depth=4):
            seen.append((sorted(sources), edges))
            return sources
        edges = {"db.t1": {"a": [{"parent": "b", "on_delete": "CASCADE"}], "zz": [{"parent": "yy", "on_delete": "X"}]}}
        with mock.patch.object(silver_round.fk, "with_actions", with_actions):
            self.run_round(members, to={m: Position("lsn", "1") for m in ("db.t1", "db.t2")}, edges=edges,
                           schema_of={"db.t1": "`c`.`s_t1`", "db.t2": "`c`.`s_t2`"}, policy_for=lambda t, o: object())
        self.assertEqual(seen, [(["a", "b"], {"a": [{"parent": "b", "on_delete": "CASCADE"}]})])

    def test_a_member_with_edges_gets_the_foreign_key_actions_wrapper(self):
        members = {"a": {"db.t1": cdc("p1"), "db.t2": cdc("p2")}}
        seen = {}

        def with_actions(sources, edges, snaps=None, depth=4):
            seen["edges"] = edges
            return sources
        with mock.patch.object(silver_round.fk, "with_actions", with_actions):
            out, calls = self.run_round(members, to={"db.t1": Position("lsn", "1"), "db.t2": Position("lsn", "2")},
                                        edges={"db.t1": {"a": [{"parent": "a", "on_delete": "CASCADE"}]}},
                                        schema_of={"db.t1": "`c`.`s_t1`", "db.t2": "`c`.`s_t2`"},
                                        policy_for=lambda t, o: object())
        self.assertEqual(seen["edges"], {"a": [{"parent": "a", "on_delete": "CASCADE"}]})   # db.t1's only
        self.assertEqual(sorted(c["schema"] for c in calls), ["`c`.`s_t1`", "`c`.`s_t2`"])   # the table is per member
        self.assertEqual(sorted(out["members"]), ["db.t1", "db.t2"])


class PerMemberOnTheBound(unittest.TestCase):
    def test_a_keyed_member_without_edges_is_a_one_member_group_with_its_own_view(self):
        """On the version bound a keyed table kept per member (its round has edges for another member) is a one-member
        group in the member's schema: its view is the member's table (no _source), its snapshot handed off by member."""
        from lfc_change_source import cdc_log
        # tables a and b; member db.t2 has the foreign key edge on a, so db.t1 (no edges) takes the own-group path
        members = {"a": {"db.t2": cdc("p2")}, "b": {"db.t1": cdc("p1")}}
        edges = {"db.t2": {"a": [{"parent": "b", "on_delete": "CASCADE"}]}}
        rec = Recorder()
        to = {"db.t1": Position("log_version", "4"), "db.t2": Position("log_version", "4")}
        extra = {"b": {"snapshot_table": {"db.t1": "c.s.snap_t1"}, "position": {"db.t1": Position("lsn", "2")}}}
        cdc_log.VERSION_BOUND = True
        try:
            with mock.patch("lfc_log_silver.flowthrough.step", rec), \
                    mock.patch.object(silver_round.fk, "with_actions", lambda s, e, snaps=None, depth=4: s):
                silver_round.apply_round(mock.MagicMock(), "`c`.`silver`", members, to, object(), extra=extra, edges=edges,
                                         schema_of={"db.t1": "`c`.`s_t1`", "db.t2": "`c`.`s_t2`"},
                                         policy_for=lambda t, o: object())
        finally:
            cdc_log.VERSION_BOUND = False
        b = [c for c in rec.calls if c["schema"] == "`c`.`s_t1`"][0]
        group = b["srcs"]["b"]
        self.assertTrue(group.own_view)                                   # the member's table, no _source
        self.assertEqual(sorted(group.members), ["db.t1"])
        self.assertEqual(b["kw"]["extra"]["b"]["snapshot_table"], {"db.t1": "c.s.snap_t1"})
        self.assertEqual(b["kw"]["extra"]["b"]["position"], {"db.t1": Position("lsn", "2")})
        self.assertEqual(b["to"], {"db.t1": Position("log_version", "4")})   # the group's position, keyed by its member

    def test_a_collated_or_whole_row_per_member_table_is_refused_on_the_bound(self):
        from lfc_change_source import cdc_log
        src = cdc("p1")
        src.whole_row = True
        cdc_log.VERSION_BOUND = True
        try:
            with self.assertRaisesRegex(ValueError, "isn't on the version bound yet"):
                silver_round._own_group("db.t1", src)
        finally:
            cdc_log.VERSION_BOUND = False

    def test_a_keyless_table_on_the_bound_is_refused_in_the_round(self):
        from lfc_change_source import cdc_log
        cdc_log.VERSION_BOUND = True
        try:
            with self.assertRaisesRegex(ValueError, "keyless table isn't on the version bound"):
                silver_round._own_group("db.t1", cdc("p1", keys=()))
        finally:
            cdc_log.VERSION_BOUND = False


if __name__ == "__main__":
    unittest.main()
