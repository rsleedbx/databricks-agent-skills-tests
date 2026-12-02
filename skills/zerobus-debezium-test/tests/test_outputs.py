"""zerobus_debezium.outputs offline: the diagram's arguments and its skip.

    python -m pytest skills/zerobus-debezium-test/tests/test_outputs.py
"""
import os
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import names, outputs, settings  # noqa: E402


def parse(*args):
    return settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--profile", "p", *args])


def fake(w, *args):
    s = parse(*args)
    return SimpleNamespace(s=s, n=names.of("rlee", s.engine, s.model, 1764400000), model_tables=[{}, {}, {}],
                           api=SimpleNamespace(host="https://ws.example"), file=lambda f: os.path.join(w, f),
                           tables=["a", "b"], t0=time.time() - 42, version="8.4.3", u1_s=20, snap_s=3,
                           results=["| `producer-streaming-1` | PASS | x |", "| `silver-1` | FAIL | y |",
                                    "| `timing-1` | OBSERVED | z |"], log=lambda *a: None)


class Diagram(unittest.TestCase):
    def test_what_the_run_made(self):
        with tempfile.TemporaryDirectory() as w:
            a = outputs.diagram_args(fake(w, "--engine", "postgres", "--sink", "zerobus"))
            for x in (["--ingest", "zerobus"], ["--engine", "postgresql"], ["--bronze", f"c.{names.of('rlee', 'postgres', 'shop', 1764400000).schema}.cdc_log"],
                      ["--producer", "Debezium Server (Zerobus sink)"], ["--model-tables", "3"]):
                self.assertIn(x, [a[i:i + len(x)] for i in range(len(a))])
            self.assertTrue(os.path.isfile(a[2]))   # the existing pipeline-diagram.py

    def test_drawn_or_skipped(self):
        calls = []

        def run(argv, **kw):
            calls.append(argv)
            return subprocess.CompletedProcess(argv, 0, "diagram\n", "")
        with tempfile.TemporaryDirectory() as w:
            outputs.diagram(fake(w), run=run)
            self.assertEqual([c[-2:] for c in calls], [["--format", "text"], ["-o", os.path.join(w, "diagram.md")]])
            calls.clear()
            outputs.diagram(fake(w, "--no-diagram"), run=run)
            self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
