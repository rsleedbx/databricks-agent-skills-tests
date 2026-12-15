"""zerobus_debezium.workspace_server offline: why the loop stops, the local files copied to the Volume only when they
change, and the notebook's widgets the same as the library's.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_workspace_server.py
"""
import ast
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import engines, workspace_server as ws  # noqa: E402

NOTEBOOK = os.path.join(HERE, "..", "notebooks", "debezium-server-zerobus.py")


class StopReason(unittest.TestCase):
    W = {**ws.WIDGETS, "idle_timeout_sec": "", "max_runtime_sec": "3600", "start_timeout_sec": "600"}

    def why(self, **kw):
        a = {"now": 100.0, "start": 0.0, "streaming": True, "state": "", "exited": None, "stop_file": False,
             "idle_for": 0.0, "w": self.W, **kw}
        return ws.stop_reason(**a)

    def test_each_trigger(self):
        self.assertEqual(self.why(), "")
        self.assertEqual(self.why(streaming=False, state=engines.FAILED), "Debezium's engine failed")
        self.assertEqual(self.why(streaming=False, now=700.0), "Debezium not streaming after 600s")
        self.assertEqual(self.why(exited=126), "Debezium Server exited with 126")
        self.assertEqual(self.why(stop_file=True), "STOP file")
        self.assertEqual(self.why(now=4000.0), "max runtime 3600s")

    def test_idle_only_with_a_timeout(self):   # without one the loop never counts the log
        self.assertEqual(self.why(idle_for=10_000.0), "")
        self.assertEqual(self.why(idle_for=120.0, w={**self.W, "idle_timeout_sec": "60"}), "no new rows for 60s")


class Files(unittest.TestCase):
    def test_restored_then_copied_only_when_changed(self):
        with tempfile.TemporaryDirectory() as d:
            local, vol = os.path.join(d, "offsets.dat"), os.path.join(d, "vol-offsets.dat")
            with open(vol, "w") as f:
                f.write("old")
            files = ws.Files([(local, vol)])
            self.assertEqual(open(local).read(), "old")   # a later run resumes from the Volume's copy
            with open(local, "w") as f:
                f.write("new")
            files.sync()
            self.assertEqual(open(vol).read(), "new")
            os.remove(vol)
            files.sync()   # unchanged: no second write
            self.assertFalse(os.path.exists(vol))


class Notebook(unittest.TestCase):
    def test_the_notebook_sets_the_library_s_widgets_and_calls_it(self):
        tree = ast.parse(open(NOTEBOOK).read())
        names = next(n.value for n in ast.walk(tree) if isinstance(n, ast.Assign)
                     and getattr(n.targets[0], "id", "") == "NAMES")
        self.assertEqual(set(ast.literal_eval(names)), set(ws.WIDGETS))
        text = open(NOTEBOOK).read()
        self.assertIn("workspace_server.run(", text)
        self.assertNotIn("subprocess.Popen", text)   # the loop is the library's


if __name__ == "__main__":
    unittest.main()
