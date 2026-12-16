"""One decider: a persisted routing round's plan is what a silver round carries out (routing.from_plan, flowthrough's
routes), and the plan says a file snapshot's export (snapshot_export) beside how it travels (snapshot_by). Offline:
plain data, no database.

    python3 -m unittest skills/lfc-routing/tests/test_from_plan.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-routing", "lfc-medallion", "lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_change_source import snapshot  # noqa: E402
from lfc_log_silver import flowthrough  # noqa: E402
from lfc_routing import routing, tables  # noqa: E402
from lfc_routing.classify import classify  # noqa: E402

SCHEMA = {"tables": [
    {"name": "Customer", "row_count": 1000,
     "columns": [{"name": "id", "type": "integer", "primary_key": True}, {"name": "name", "type": "string"}]},
    {"name": "orders", "row_count": 1000,
     "columns": [{"name": "id", "type": "integer", "primary_key": True}, {"name": "cust", "type": "integer"}]}]}
LOG = "`c`.`s`.`cdc_log`"


def plan(policy: dict) -> dict:
    return classify(SCHEMA, decisions={"policy": policy})


class FromPlan(unittest.TestCase):
    def test_a_route_a_table_on_its_own_log(self):
        got = routing.from_plan(plan({"engine": "cockroachdb"})["tables"], {"customer": LOG, "orders": LOG})
        self.assertEqual(set(got), {"customer", "orders"})   # the plan's Customer, case-insensitively
        self.assertTrue(all(r.log == LOG for r in got.values()))
        self.assertTrue(all(r.silver in routing.METHODS for r in got.values()))

    def test_a_table_the_plan_lacks_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no route in the plan for district"):
            routing.from_plan(plan({})["tables"], {"customer": LOG, "district": LOG})

    def test_an_own_log_not_split_says_so(self):
        p = plan({"own_log_events_per_s": 0.0})   # every table busy enough for a log of its own
        got = routing.from_plan(p["tables"], {"customer": LOG})
        self.assertEqual(got["customer"].log, LOG)
        self.assertIn("not split", got["customer"].why)

    def test_flowthrough_refuses_a_source_without_a_route(self):
        r = routing.from_plan(plan({})["tables"], {"customer": LOG})
        with self.assertRaisesRegex(ValueError, "no route for orders"):
            flowthrough.planned(r, {"customer": object(), "orders": object()})


KEYLESS = {"tables": [{"name": "history", "row_count": 30000,
                       "columns": [{"name": "h_c_id", "type": "integer"}, {"name": "h_data", "type": "string"}]}]}


class Keyless(unittest.TestCase):
    """The plan says what silver does with a table that has no key (silver.method_of)."""

    def test_with_before_images_it_is_merged_by_its_whole_row(self):
        r = classify(KEYLESS, decisions={"policy": {"keyless_whole_row": True}})["tables"]["history"]["route"]
        self.assertEqual((r["silver"], r["group"], r["history"]), ("merge_changed", "", False))
        self.assertIn("whole row", r["why"])

    def test_without_them_it_is_appended(self):
        r = classify(KEYLESS)["tables"]["history"]["route"]
        self.assertEqual(r["silver"], "shared")   # its cell; silver appends whatever it is
        self.assertIn("appended", r["why"])

    def test_a_keyed_table_is_left_alone(self):
        r = classify(SCHEMA, decisions={"policy": {"keyless_whole_row": True}})["tables"]["orders"]["route"]
        self.assertEqual(r["silver"], "shared")


class SnapshotExport(unittest.TestCase):
    def test_the_export_beside_how_it_travels(self):
        self.assertEqual(snapshot.export("volume", "cockroachdb"), "parquet")         # copied through a machine
        self.assertEqual(snapshot.export("object_store", "cockroachdb"), "parquet")   # straight to storage
        self.assertEqual(snapshot.export("volume", "postgres"), "csv")
        self.assertEqual(snapshot.export("qbc", "cockroachdb"), "")                   # a query: no files
        self.assertTrue(all(c.export in snapshot.EXPORTS + ("",)
                            for m in snapshot.METHODS.values() for c in m.engines.values()))

    def test_the_plan_row_carries_it(self):
        p = plan({"engine": "cockroachdb", "snapshot_method": "volume", "snapshot_small": ""})
        rows = {r["tbl"]: r for r in tables.plan_rows(p, round_=2)}
        self.assertEqual(rows["orders"]["snapshot_by"], "volume")
        self.assertEqual(rows["orders"]["snapshot_export"], "parquet")
        self.assertIs(rows["orders"]["history"], False)
        self.assertEqual(set(tables.PLAN_COLUMNS) - set(rows["orders"]), set())

    def test_a_query_snapshot_has_none(self):
        p = plan({"engine": "cockroachdb", "snapshot_method": "qbc", "snapshot_small": ""})
        self.assertIsNone(tables.plan_rows(p, round_=1)[0]["snapshot_export"])


class Migrate(unittest.TestCase):
    """A routing_plan made before snapshot_export and history gains them, so a round's INSERT finds them."""

    def test_an_older_plan_table_gains_the_new_columns(self):
        old = [c for c in tables.PLAN_COLUMNS if c not in ("snapshot_export", "history")]
        ran = []

        class Session:
            def sql(self, q):
                ran.append(q)
                rows = [(c, "string", None) for c in old] if q.startswith("DESCRIBE") else []
                return type("R", (), {"collect": lambda self: rows})()

        self.assertEqual(tables.migrate(Session(), "`c`.`s`"), ["snapshot_export", "history"])
        self.assertIn("ADD COLUMNS (`snapshot_export` STRING COMMENT", ran[-1])
        self.assertIn("`history` BOOLEAN COMMENT", ran[-1])


if __name__ == "__main__":
    unittest.main()
