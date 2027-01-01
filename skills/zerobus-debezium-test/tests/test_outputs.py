"""zerobus_debezium.outputs offline: the diagram's arguments and its skip, the performance record's shape and where
it goes; source.retry_waits; the flags the shell had and this route dropped.

    python -m pytest skills/zerobus-debezium-test/tests/test_outputs.py
"""
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import names, outputs, settings, source  # noqa: E402
from zerobus_debezium.route import claim  # noqa: E402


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


class Dashboard(unittest.TestCase):
    def test_on_by_default_for_every_engine(self):   # each run's silver gets its dashboard; --no-dashboard: none
        for e in ("cockroachdb", "sqlserver", "mysql", "postgres", "oracle"):
            self.assertTrue(parse("--engine", e).dashboard)
        self.assertFalse(parse("--no-dashboard").dashboard)


class PerfRecord(unittest.TestCase):
    def test_the_shells_record(self):
        with tempfile.TemporaryDirectory() as w:
            r = outputs.record(fake(w, "--engine", "mysql"), "azure", "eastus", today="2026-12-02")
        self.assertEqual(r["run_id"], "2026-12-02-zb-mysql-shop-1764400000")
        self.assertEqual(r["scenario"], "zerobus-silver-rounds")
        self.assertEqual((r["config"]["source"], r["config"]["cloud"], r["config"]["compute"]), ("mysql", "azure", "serverless"))
        m = r["metrics"]
        self.assertEqual((m["claims_passed"], m["claims_failed"], m["producers_streaming"], m["first_update_s"]), (1, 1, 1, 20))
        self.assertNotIn("second_update_s", m)   # not measured: left out
        self.assertGreaterEqual(m["run_s"], 42)
        self.assertEqual(r["notes"], "producer-streaming-1=PASS silver-1=FAIL")

    def test_sent_only_with_record_sh(self):
        with tempfile.TemporaryDirectory() as w:
            runs = os.path.join(w, "runs")
            os.makedirs(runs)
            v = fake(w, "--perf-dir", runs)
            self.assertIsNone(outputs.perf_dir(v.s))   # no record.sh one level up
            with open(os.path.join(w, "record.sh"), "w") as f:
                f.write("#!/bin/sh\ncat > \"$LFC_PERF_DIR/got.json\"\n")
            os.chmod(os.path.join(w, "record.sh"), 0o755)
            self.assertEqual(outputs.perf_dir(v.s), runs)
            from unittest import mock
            with mock.patch("lfc_rest.uc.metastore_summary", return_value={"cloud": "azure", "region": "eastus"}):
                outputs.perf_record(v)
            with open(os.path.join(runs, "got.json")) as f:
                self.assertEqual(json.loads(f.read())["config"]["region"], "eastus")


class Flags(unittest.TestCase):
    def test_retry_waits(self):
        w = source.retry_waits(120)
        self.assertEqual(w[:3], (15, 30, 45))
        self.assertEqual(max(w), 120)
        self.assertGreaterEqual(sum(w), 7200)
        self.assertLess(sum(w[:-1]), 7200)

    def test_dropped_flags_refused(self):   # the shell's; nothing here reads them, so they aren't taken silently
        for flag in ("--yb-connector-class", "--record-out", "--record-run", "--fk-in-pipeline"):
            with self.assertRaises(SystemExit):
                parse(flag, "x") if flag != "--fk-in-pipeline" else parse(flag)


class Claim(unittest.TestCase):
    """route.claim (the route's and bronze_rounds's claims): the record the run's report keeps and the PASS or FAIL line."""

    def test_record_and_line(self):
        results = []
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            claim(results, "postgres", "snapshot", 1, "rows 10")
            claim(results, "postgres", "silver-1", "", "no rows")
        self.assertEqual(results, [{"claim": "snapshot", "ok": True, "detail": "rows 10"},
                                   {"claim": "silver-1", "ok": False, "detail": "no rows"}])
        self.assertEqual(out.getvalue(), "PASS postgres snapshot: rows 10\nFAIL postgres silver-1: no rows\n")


if __name__ == "__main__":
    unittest.main()

