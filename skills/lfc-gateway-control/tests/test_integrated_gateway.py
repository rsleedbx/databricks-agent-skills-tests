"""lfc_gateway_control.integrated_gateway offline: the objects, the pipeline made or brought up to date, a validate-only
update started only when none runs."""
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-rest", "lfc-change-source", "lfc-pipeline-watch", "lfc-gateway-control"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_gateway_control import integrated_gateway as ic

P = "lfc_change_source.pipeline."


class Integrated(unittest.TestCase):
    def test_one_destination_a_source_table(self):
        o = ic.objects("db", ["t1", "t2"], ["a"], "cat", "stg")
        self.assertEqual([x["table"]["destination_table"] for x in o], ["t1__a", "t2__a"])
        self.assertEqual(o[0]["table"]["source_schema"], "t1")
        self.assertEqual({x["table"]["destination_schema"] for x in o}, {"stg"})

    def test_made_when_missing(self):
        o = ic.objects("db", ["t1"], ["a"], "cat", "stg")
        with mock.patch(P + "find", return_value=[]), mock.patch(P + "create", return_value="p1") as mk:
            self.assertEqual(ic.ensure(None, "n", "conn", "cat", "stg", o), ("p1", True))
        spec = mk.call_args.args[1]
        self.assertEqual(spec["ingestion_definition"]["connector_type"], "CDC")
        self.assertEqual((spec["catalog"], spec["schema"]), ("cat", "stg"))

    def test_existing_edited_only_on_a_change_and_refused_when_not_integrated(self):
        o = ic.objects("db", ["t1"], ["a"], "cat", "stg")
        cur = {"name": "n", "ingestion_definition": {"connection_name": "conn", "connector_type": "CDC", "objects": o}}
        with mock.patch(P + "find", return_value=["p1"]), mock.patch(P + "spec", return_value=cur), \
             mock.patch(P + "edit") as ed:
            self.assertEqual(ic.ensure(None, "n", "conn", "cat", "stg", o), ("p1", False))
            ed.assert_not_called()
            o2 = ic.objects("db", ["t1", "t2"], ["a"], "cat", "stg")
            ic.ensure(None, "n", "conn", "cat", "stg", o2)
            self.assertEqual(ed.call_args.args[2]["ingestion_definition"]["objects"], o2)
        gw = {"name": "n", "gateway_definition": {}}
        with mock.patch(P + "find", return_value=["p1"]), mock.patch(P + "spec", return_value=gw), \
             self.assertRaises(RuntimeError):
            ic.ensure(None, "n", "conn", "cat", "stg", o)

    def test_capture_only_when_idle(self):
        with mock.patch(P + "get", return_value={"state": "RUNNING"}), mock.patch(P + "start_update") as st:
            self.assertIsNone(ic.capture(None, "p1"))
            st.assert_not_called()
        with mock.patch(P + "get", return_value={"state": "IDLE"}), \
             mock.patch(P + "start_update", return_value="u1") as st:
            self.assertEqual(ic.capture(None, "p1"), "u1")
            st.assert_called_once_with(None, "p1", validate_only=True)


if __name__ == "__main__":
    unittest.main()
