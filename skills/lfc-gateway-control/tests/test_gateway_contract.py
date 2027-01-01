"""Offline checks of lfc_gateway_control.gateway_contract: the claims' shape, the rendered contract and the manager-backup edit.

    PYTHONPATH=<the skills' scripts dirs> python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..")
for _s in ("lfc-gateway-control", "lfc-rest", "lfc-change-source", "lfc-pipeline-watch"):
    sys.path.insert(0, os.path.join(SKILLS, _s, "scripts"))
from lfc_gateway_control import gateway_contract as gc  # noqa: E402


class Claims(unittest.TestCase):
    def test_every_claim_complete(self):
        ids = [c["id"] for c in gc.CLAIMS]
        self.assertEqual(len(ids), len(set(ids)))
        for c in gc.CLAIMS:
            self.assertIn(c["status"], ("tested", "refuted"), c["id"])
            self.assertTrue(c["behavior"] and c["how"], c["id"])

    def test_not_public_ids_are_not_claims(self):
        ids = {c["id"] for c in gc.CLAIMS}
        self.assertEqual(len(gc.NOT_PUBLIC_IDS), len(set(gc.NOT_PUBLIC_IDS)))
        self.assertFalse(ids & set(gc.NOT_PUBLIC_IDS))

    def test_render_has_the_route_table_and_every_claim(self):
        md = gc.render()
        self.assertIn("| Route | Works? | Where CDC starts | How | Cost |", md)
        for c in gc.CLAIMS:
            self.assertIn(f"### {c['id']}", md)

    def test_reference_is_rendered(self):
        ref = Path(HERE).parent / "references" / "gateway-contract.md"
        self.assertEqual(ref.read_text(), gc.render(),
                         "re-run: python3 -m lfc_gateway_control.gateway_contract render --out " + str(ref))


class ManagerBackup(unittest.TestCase):
    def test_completed_snapshot_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "m.sqlite"
            con = sqlite3.connect(db)
            con.execute("CREATE TABLE job (id, type, status, exit_code, configuration)")
            con.commit()
            con.close()
            jid = gc.completed_snapshot_job(db, "c", "s", "t", 123)
            con = sqlite3.connect(db)
            row = con.execute("SELECT id, type, status, configuration FROM job").fetchone()
            con.close()
            self.assertEqual(row[:3], (jid, "SNAPSHOT", "COMPLETED"))
            self.assertIn('"snapshotTimestamp":123', row[3])


if __name__ == "__main__":
    unittest.main()
