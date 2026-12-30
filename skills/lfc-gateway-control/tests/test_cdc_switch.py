"""Offline checks of lfc_gateway_control.cdc_switch: which step a tracker row needs, and where the gateway goes.

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import unittest

import _paths  # noqa: F401  (puts the script folders on sys.path)
from lfc_gateway_control import cdc_switch as cs

ROW = {"schemaName": "dbo", "tableName": "t2", "oldCaptureInstance": "lakeflow_dbo_t2_2",
       "newCaptureInstance": "lakeflow_dbo_t2_1", "pendingAddColumn": 0, "triggerReinit": 0, "ddlStatement": ""}


class Plan(unittest.TestCase):
    def test_each_row_its_step(self):
        self.assertEqual(cs.plan(ROW), "pending")
        self.assertEqual(cs.plan({**ROW, "oldCaptureInstance": None, "pendingAddColumn": 1}), "pending")   # queued
        self.assertEqual(cs.plan({**ROW, "triggerReinit": 1}), "reinit")
        self.assertEqual(cs.plan({**ROW, "ddlStatement": "ALTER TABLE t ADD CONSTRAINT pk PRIMARY KEY (id)"}), "reinit")
        self.assertEqual(cs.plan({**ROW, "oldCaptureInstance": None, "ddlStatement": "ALTER TABLE t ADD CONSTRAINT "
                                  "ck CHECK (n > 0)"}), "none")
        self.assertIn("WHERE oldCaptureInstance IS NOT NULL OR pendingAddColumn = 1", cs.tracker_sql("1_7"))

    def test_primary_while_pending_then_back(self):
        self.assertEqual(cs.decide([ROW], "sec", "sec", "pri"), "pri")
        self.assertIsNone(cs.decide([ROW], "pri", "sec", "pri"))                 # stays until the switch is done
        self.assertEqual(cs.decide([], "pri", "sec", "pri"), "sec")
        self.assertIsNone(cs.decide([], "sec", "sec", "pri"))
        self.assertIsNone(cs.decide([{**ROW, "oldCaptureInstance": None, "ddlStatement": "x"}], "sec", "sec", "pri"))


if __name__ == "__main__":
    unittest.main()
