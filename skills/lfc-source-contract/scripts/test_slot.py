"""lfc_source_contract.slot offline: the ssh words (your key, or the admin login as an owner), ssh's own failures tried
again, a refused key not, words checked before ssh, the contract with and without a connection. End to end through a fake
ssh: lfc-source-cloud-vm's test-slot-source.sh."""
import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lfc_source_contract import slot

UP = {"contract": 1, "name": "pg1", "engine": "postgres", "host": "203.0.113.10", "port": 30000, "user": "lfc_user",
      "password": "Lfc1pw", "database": "postgres"}


def done(rc, out="", err=""):
    return subprocess.CompletedProcess([], rc, out, err)


class Words(unittest.TestCase):
    def test_own_key_or_admin_as_owner(self):
        s = slot.Slot("203.0.113.10", "pg1", key="/k")
        self.assertEqual(s.words()[-1], "slot@203.0.113.10")
        a = slot.Slot("203.0.113.10", "pg1", owner="alice", admin_key="/a")
        self.assertEqual(a.words()[-5:], ["azureuser@203.0.113.10", "sudo", "/usr/local/sbin/lfc-slot", "--owner", "alice"])
        self.assertEqual(a.words()[1:3], ["-i", "/a"])

    def test_bad_words_refused_before_ssh(self):
        for bad in (lambda: slot.Slot("h;x", "pg1"), lambda: slot.Slot("h", "a b"),
                    lambda: slot.Slot("h", "pg1", owner="x;y", admin_key="/a")):
            with self.assertRaises(slot.Fail) as x:
                bad()
            self.assertEqual(x.exception.rc, 2)
        with mock.patch.object(slot.subprocess, "run") as run, self.assertRaises(slot.Fail):
            slot.Slot("h", "pg1").run(["sql", "pg1", "$(id)"])
        run.assert_not_called()


class Retry(unittest.TestCase):
    def test_ssh_failure_retried_then_answer(self):
        s = slot.Slot("h", "pg1")
        with mock.patch.object(slot.subprocess, "run", side_effect=[done(255, err="timed out"), done(0, "1\n")]) as run, \
                mock.patch.object(slot.time, "sleep"), mock.patch("sys.stderr"):
            self.assertEqual(s.sql("SELECT 1;"), "1\n")
        self.assertEqual(run.call_count, 2)

    def test_refused_key_not_retried(self):
        s = slot.Slot("h", "pg1")
        with mock.patch.object(slot.subprocess, "run", return_value=done(255, err="Permission denied")) as run:
            with self.assertRaises(RuntimeError):
                s.sql("SELECT 1;")
        self.assertEqual(run.call_count, 1)


class Ssh(unittest.TestCase):
    def test_argv_and_retry_alone(self):   # scripts that reach a VM without a slot call these
        argv = slot.ssh_argv("h", "~/k", "u", "uptime")
        self.assertEqual(argv[-2:], ["u@h", "uptime"])
        self.assertIn("IdentitiesOnly=yes", argv)
        runs = [done(255, err="reset"), done(255, err="reset"), done(0, "up\n")]
        waits = []
        got = slot.run_retrying(lambda a, **k: runs.pop(0), argv, waits=(1, 2, 3), sleep=waits.append)
        self.assertEqual((got.stdout, waits), ("up\n", [1, 2]))
        self.assertEqual(slot.run_retrying(lambda a, **k: done(255, err="x"), argv, waits=(), sleep=waits.append)
                         .returncode, 255)   # no waits left: the failure is the answer
        locked = [done(125, err='Error: looking up container "x" in database: database is locked'), done(0, "ok\n")]
        got = slot.run_retrying(lambda a, **k: locked.pop(0), argv, waits=(4,), sleep=waits.append)
        self.assertEqual((got.stdout, waits[-1]), ("ok\n", 4))   # Podman's state busy: tried again
        self.assertEqual(slot.run_retrying(lambda a, **k: done(1, err="syntax"), argv, waits=(9,), sleep=waits.append)
                         .returncode, 1)   # the command's own failure: not tried again

    def test_ssh_run_a_command_on_stdin_or_with_input(self):
        calls, waits = [], []

        def run(argv, input=None, **kw):
            calls.append((argv[-1], input))
            return done(255, err="reset") if len(calls) == 1 else done(0, "ok\n")
        vm = slot.ssh_run("h", "~/k", "u", sudo=False, waits=(7,), run=run, sleep=waits.append)
        self.assertEqual(vm("podman ps"), "ok\n")
        self.assertEqual((calls[-1], waits), (("bash -s", "podman ps"), [7]))   # retried once, the command on stdin
        vm("cat > /tmp/f", input="secret")
        self.assertEqual(calls[-1], ("bash -c 'cat > /tmp/f'", "secret"))      # data on stdin, the command an argument
        root = slot.ssh_run("h", "~/k", run=lambda a, input=None, **k: done(0, a[-1]))
        self.assertEqual(root("x"), "sudo bash -s")
        with self.assertRaises(RuntimeError):
            slot.ssh_run("h", "~/k", waits=(), run=lambda a, **k: done(1, err="no"))("false")


class SqlArgs(unittest.TestCase):
    def test_database_first_client_flags_ignored(self):
        env = {"SLOT_HOST": "h", "SLOT_NAME": "pg1"}
        with mock.patch.dict(os.environ, env), mock.patch.object(slot.Slot, "run", return_value=done(0)) as run, \
                mock.patch.object(slot.sys, "stdin", mock.Mock(read=lambda: "SELECT 1;")):
            slot.slot_sql(["tpch", "-F", "|"])
            slot.slot_sql([])
            slot.slot_sql(["tpch", "--env"])
            slot.slot_sql(["", "-F", "|"])
        self.assertEqual(run.call_args_list[0].args[0], ["sql", "pg1", "tpch"])
        self.assertEqual(run.call_args_list[1].args[0], ["sql", "pg1"])
        self.assertEqual(run.call_args_list[2].args[0], ["info", "pg1"])
        self.assertEqual(run.call_args_list[3].args[0], ["sql", "pg1"])


class Contract(unittest.TestCase):
    def test_connection_keeps_the_password_out(self):
        s = slot.Slot("203.0.113.10", "pg1")
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SLOT_KEY", None)
            c = slot.contract(UP, s, connection="me_pg1")
            p = slot.contract(UP, s)
        self.assertNotIn("password", c)
        self.assertEqual(c["connection"], "me_pg1")
        self.assertEqual(p["password"], "Lfc1pw")
        self.assertTrue(c["sql_cmd"].startswith("env SLOT_HOST=203.0.113.10 SLOT_NAME=pg1 python3 -I "))
        self.assertTrue(c["sql_cmd"].endswith("slot.py sql"))
        self.assertEqual(c["database"], "postgres")


class Relay(unittest.TestCase):
    """relay: new files copied once, in the host's order (a RESOLVED mark after the files before it), in batches."""

    def setUp(self):
        import io
        import tarfile
        self.host = {}   # path -> bytes, insertion order = written order

        def get(paths):
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w") as tf:
                for p in reversed(paths):   # the tar's own order mustn't matter
                    ti = tarfile.TarInfo(p)
                    ti.size = len(self.host[p])
                    tf.addfile(ti, io.BytesIO(self.host[p]))
            return buf.getvalue()
        from lfc_source_contract import relay
        self.put = []
        self.r = relay.Relay(lambda: [(p, len(b), i) for i, (p, b) in enumerate(self.host.items())], get,
                             lambda p, b: self.put.append((p, b)), batch_bytes=10)

    def test_in_order_once_in_batches(self):
        self.host.update({"d/1.ndjson": b"aaaaaaaa", "d/2.ndjson": b"bbbbbbbb", "d/1.RESOLVED": b"r"})
        self.assertEqual(self.r.once(), ["d/1.ndjson"])   # a batch a lane a pass (batch_bytes 10)
        self.assertEqual(self.r.backlog, 2)
        self.assertEqual(self.r.once(), ["d/2.ndjson", "d/1.RESOLVED"])
        self.assertEqual([p for p, _ in self.put], ["d/1.ndjson", "d/2.ndjson", "d/1.RESOLVED"])
        self.assertEqual(self.r.once(), [])
        self.host["d/2.RESOLVED"] = b"r2"
        self.assertEqual(self.r.once(), ["d/2.RESOLVED"])
        self.assertEqual(self.put[-1], ("d/2.RESOLVED", b"r2"))
        self.assertEqual(self.r.batches([("a", 8, 0), ("b", 8, 1), ("c", 1, 2)]), [["a"], ["b", "c"]])

    def test_a_big_lane_doesn_t_hold_back_another(self):   # the export's files, then a table's changes
        self.host.update({f"_snapshot/t/{i}.parquet": b"x" * 9 for i in range(5)})
        self.host.update({"orders/d/1.ndjson": b"c", "orders/d/1.RESOLVED": b"r"})
        landed = []
        first = self.r.once(then=landed.append)
        self.assertIn("orders/d/1.RESOLVED", first)   # in the first pass, beside one export batch
        self.assertEqual(landed, [["_snapshot/t/0.parquet", "orders/d/1.ndjson", "orders/d/1.RESOLVED"]])   # landed once

    def test_a_caller_s_lanes(self):   # each table's export its own lane: copied side by side, not one at a time
        self.r.lane = lambda p: "/".join(p.split("/", 2)[:2]) if p.startswith("_snapshot/") else p.split("/", 1)[0]
        self.host.update({"_snapshot/a/0.parquet": b"x" * 9, "_snapshot/a/1.parquet": b"x" * 9,
                          "_snapshot/b/0.parquet": b"y" * 9})
        self.assertEqual(sorted(self.r.once()), ["_snapshot/a/0.parquet", "_snapshot/b/0.parquet"])
        self.assertEqual(sorted(self.r.lanes), ["_snapshot/a", "_snapshot/b"])

    def test_stats_per_lane_group(self):   # the export's lane apart from the changes'
        from lfc_source_contract import relay
        self.host.update({"_snapshot/t/0.parquet": b"x" * 8, "orders/d/1.ndjson": b"c"})
        self.r.once()
        exp = relay.stats(self.r.lanes, lambda k: k == "_snapshot")
        chg = relay.stats(self.r.lanes, lambda k: k != "_snapshot")
        self.assertEqual((exp["files"], exp["bytes"], chg["files"], chg["bytes"]), (1, 8, 1, 1))
        self.assertTrue(all(k in exp for k in ("get_s", "put_s", "get_mb_s", "put_mb_s")))

    def test_follow_says_a_failure_and_goes_on(self):
        import threading
        stop, said = threading.Event(), []
        self.r.ls = mock.Mock(side_effect=[RuntimeError("ssh"), []])
        stop.set()   # one pass then the last: the failure said, the second pass clean
        self.r.follow(stop, every_s=0, log=said.append)
        self.assertEqual(len(said), 1)
        self.assertIn("ssh", said[0])


if __name__ == "__main__":
    unittest.main()
