"""lfc_classic.status on fakes: the driver's facts code runs (locally, reading only), each problem gets its fix
anchor, a terminated cluster says the database is gone, the block names what's running, and every anchor is a
heading in references/debugging.md.

    python3 -m unittest skills/lfc-source-classic/tests/test_status.py
"""
import io
import json
import os
import re
import sys
import unittest
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
SK = os.path.join(HERE, "..", "..")
for p in ("lfc-source-classic", "lfc-rest", "lfc-change-source", "lfc-source-cloud-vm"):
    sys.path.insert(0, os.path.join(SK, p, "scripts"))
from lfc_classic import TEST_ONLY, status  # noqa: E402

PAGE = os.path.join(SK, "lfc-source-classic", "references", "debugging.md")


def facts(**kw):
    f = {"slots": ["postgres"], "db_ready": True, "listening": True,
         "position": {"slots": "dbz_slot\tt\t0/1A\t0/1B\t16", "publications": "dbz_publication"},
         "dbz_pids": ["4242"], "dbz_dir": "/tmp/debezium-server-x", "dbz_state": status.READY, "dbz_errors": [],
         "offsets": {"bytes": 512, "age_s": 30}, "disk_free_pct": 60.0}
    f.update(kw)
    return f


class FakeApi:
    def __init__(self, state="RUNNING", out=None):
        self.state, self.out = state, out

    def pages(self, path, key, limit=None, **q):
        return iter([{"cluster_name": "me-lfc-classic-postgres", "cluster_id": "c1"}])

    def get(self, path, **q):
        return {"state": self.state}

    def me(self):
        return {"userName": "me@example.com"}


class FakeShell:
    def __init__(self, out):
        self.out, self.codes = out, []

    def __call__(self, api, cid):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def python(self, code, timeout_s=900):
        self.codes.append(code)
        return self.out


class FactsCode(unittest.TestCase):
    def test_runs_and_reads_only(self):
        """The code sent to the driver runs here too (no driver paths: no database, no Debezium) and gives facts."""
        code = status.facts_code("postgres", "", "", "", 5)
        buf = io.StringIO()
        with redirect_stdout(buf):
            exec(compile(code, "facts", "exec"), {})
        f = status.parse(buf.getvalue())
        self.assertIn("dbz_pids", f)
        self.assertFalse(f["db_ready"])
        self.assertEqual(set(f["position"]), {"slots", "publications"})
        for word in ("rm ", "DROP", "INSERT", "DELETE", "kill", "open(st, \"w"):
            self.assertNotIn(word, code)

    def test_no_status_line(self):
        with self.assertRaisesRegex(RuntimeError, "no status line"):
            status.parse("Traceback ...")


class Problems(unittest.TestCase):
    def anchors(self, state="RUNNING", engine="postgres", **kw):
        return [fix for _, fix in status.problems(state, engine, facts(**kw))]

    def test_healthy(self):
        self.assertEqual(self.anchors(), [])

    def test_terminated_cluster_only_that(self):
        self.assertEqual(self.anchors(state="TERMINATED"), ["cluster-terminated"])

    def test_database_down(self):
        self.assertIn("db-not-up", self.anchors(db_ready=False))
        self.assertIn("db-not-up", self.anchors(listening=False))

    def test_debezium_not_started_or_exited(self):
        self.assertIn("debezium-not-started", self.anchors(dbz_dir=None, dbz_pids=[]))
        self.assertIn("debezium-exited", self.anchors(dbz_pids=[]))
        self.assertIn("debezium-engine-failed", self.anchors(dbz_state=status.FAILED))

    def test_log_lines_mapped(self):
        got = self.anchors(dbz_errors=[
            "2026 ERROR [io.debezium] UC token is in invalid format",
            "2026 ERROR [zerobus] PERMISSION_DENIED error 4024",
            "2026 ERROR Address already in use"])
        self.assertEqual([a for a in got if a.startswith(("zerobus", "debezium-port"))],
                         ["zerobus-token", "zerobus-grants", "debezium-port"])

    def test_offsets_and_log_stale(self):
        self.assertIn("offsets-stuck", self.anchors(offsets={"bytes": 9, "age_s": status.STALE_S + 1}))
        self.assertNotIn("offsets-stuck", self.anchors(dbz_pids=[], offsets={"bytes": 9, "age_s": 99999}))
        self.assertIn("no-rows", self.anchors(log_last_write_age_s=status.STALE_S + 1, log_rows=5))
        self.assertIn("no-rows", self.anchors(log_error="TABLE_OR_VIEW_NOT_FOUND"))

    def test_postgres_slot_and_publication(self):
        self.assertIn("pg-slot", self.anchors(position={"slots": "", "publications": "p"}))
        self.assertIn("pg-slot", self.anchors(position={"slots": "dbz_slot\tf\t0/1\t0/2\t1", "publications": "p"}))
        self.assertIn("pg-publication", self.anchors(position={"slots": "dbz_slot\tt\t0/1\t0/2\t1",
                                                                "publications": ""}))

    def test_sqlserver_agent(self):
        got = self.anchors(engine="sqlserver", position={"agent": "0", "cdc_databases": ""})
        self.assertEqual(got.count("sqlserver-agent"), 2)
        self.assertEqual(self.anchors(engine="sqlserver", position={"agent": "2", "cdc_databases": "lfc"}), [])

    def test_disk_and_producer(self):
        self.assertIn("disk-full", self.anchors(disk_free_pct=4.0))
        self.assertIn("debezium-exited", self.anchors(producer={"state": "failed", "why": "Debezium Server exited"}))

    def test_every_anchor_is_on_the_page(self):
        with open(PAGE) as fh:
            heads = {re.sub(r"[^a-z0-9 -]", "", h.lower()).strip().replace(" ", "-")
                     for h in re.findall(r"^#+ (.+)$", fh.read(), re.M)}
        with open(status.__file__) as fh:
            code = fh.read()
        used = set(re.findall(r'"([a-z0-9]+(?:-[a-z0-9]+)+)"\)', code)) | {fix for _, fix in status.LOG_FIXES}
        used = {u for u in used if not u.startswith("lfc-")}
        self.assertTrue(used)
        self.assertEqual(used - heads, set())


class Block(unittest.TestCase):
    def test_running_block_and_exit(self):
        out = status.MARK + json.dumps(facts(dbz_pids=[]))
        sh = FakeShell(out)
        text, probs = status.status(FakeApi(), "me-lfc-classic-postgres", "postgres", shell=sh)
        self.assertIn(TEST_ONLY, text)
        self.assertIn("debezium: not running", text)
        self.assertIn("fix: skills/lfc-source-classic/references/debugging.md#debezium-exited", text)
        self.assertEqual(len(sh.codes), 1)

    def test_engine_from_the_one_slot_record(self):
        sh = FakeShell(status.MARK + json.dumps(facts()))
        text, probs = status.status(FakeApi(), "me-lfc-classic-postgres", "", shell=sh)
        self.assertEqual(len(sh.codes), 2)   # the second with postgres's probes
        self.assertIn("pg_replication_slots", sh.codes[1])
        self.assertIn("database: postgres", text)
        self.assertEqual(probs, [])

    def test_terminated_no_shell(self):
        sh = FakeShell("")
        text, probs = status.status(FakeApi(state="TERMINATED"), "me-lfc-classic-postgres", "postgres", shell=sh)
        self.assertEqual(sh.codes, [])
        self.assertIn("#cluster-terminated", text)

    def test_main_exit_code(self):
        api = FakeApi(state="TERMINATED")
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = status.main(["--name", "me-lfc-classic-postgres"], api=api)
        self.assertEqual(rc, 1)
        self.assertIn("cluster: TERMINATED", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
