"""lfc_source_contract.classic_slot and driver_slot offline: Slot's words (up, sql, files) through a fake execution
context that runs each command in local bash, so driver_slot itself answers them from a slot record in a temp folder
(its client: cat); stdin whole, output kept whole, a cut one refused, no get or container; relay.from_slot of it lists
the files in place (nothing copied), in lanes and order.

    python3 -I skills/lfc-source-contract/scripts/test_classic_slot.py
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lfc_source_contract import classic_slot, driver_slot, relay  # noqa: E402
from lfc_source_contract.slot import Fail  # noqa: E402


class Shell:
    """An execution context: each command in local bash, the driver's paths moved into tmp."""

    def __init__(self, tmp):
        self.tmp, self.cmds, self.keeps, self.entered, self.exited = tmp, [], [], 0, 0
        self.driver = os.path.join(tmp, "bin", "driver_slot.py")

    def __enter__(self):
        self.entered += 1
        return self

    def __exit__(self, *exc):
        self.exited += 1

    def _bash(self, cmd):
        cmd = cmd.replace(classic_slot.DRIVER, self.driver).replace(os.path.dirname(classic_slot.DRIVER),
                                                                     os.path.dirname(self.driver))
        env = dict(os.environ, LFC_SLOT_HOME=os.path.join(self.tmp, "slots"))
        p = subprocess.run(["bash", "-c", cmd.replace("python3 ", f"{sys.executable} -I ")], capture_output=True,
                           text=True, env=env)
        return p.returncode, p.stdout, p.stderr

    def check(self, cmd, timeout_s=900):
        self.cmds.append(cmd)
        rc, out, err = self._bash(cmd)
        if rc:
            raise RuntimeError(err or out)
        return out

    def run(self, cmd, timeout_s=900, keep=20000):
        self.cmds.append(cmd)
        self.keeps.append(keep)
        return self._bash(cmd)


class Classic(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.files = os.path.join(self.tmp, "volume", "cockroachdb")
        os.makedirs(os.path.join(self.tmp, "slots"))
        rec = {"engine": "cockroachdb", "sql": ["cat"], "database": "--database={}", "ready": "true",
               "files": self.files, "login": {"host": "localhost", "port": 26257, "user": "root"}}
        with open(os.path.join(self.tmp, "slots", "cockroachdb.json"), "w") as f:
            json.dump(rec, f)
        self.sh = Shell(self.tmp)
        self.s = classic_slot.ClassicSlot(None, "1224-x", "cockroachdb", shell=self.sh)

    def tearDown(self):
        import shutil
        shutil.rmtree(self.tmp)

    def test_driver_put_once_and_context_closed(self):
        with self.s:
            self.s.sql("SELECT 1;\n")
            self.s.sql("SELECT 2;\n")
        self.assertTrue(os.path.isfile(self.sh.driver))
        self.assertEqual((self.sh.entered, self.sh.exited), (1, 1))
        self.assertEqual(sum("base64 -d >" in c for c in self.sh.cmds), 1)

    def test_sql_stdin_whole_output_kept_whole(self):
        text = "SELECT 'it''s', \"x\";\n" * 3 + "SELECT $$a b$$;\n"
        with self.s:
            self.assertEqual(self.s.sql(text), text)   # the client (cat) got stdin as it was
            self.assertEqual(self.sh.keeps[-1], classic_slot.KEEP)

    def test_a_cut_output_refused(self):
        class Long(Shell):
            def run(self, cmd, timeout_s=900, keep=20000):
                return 0, "x" * keep, ""
        s = classic_slot.ClassicSlot(None, "1224-x", "cockroachdb", shell=Long(self.tmp))
        old = classic_slot.KEEP
        classic_slot.KEEP = 10
        try:
            with s, self.assertRaisesRegex(RuntimeError, "was cut"):
                s.sql("SELECT 1;")
        finally:
            classic_slot.KEEP = old

    def test_up_gives_the_login_without_a_password(self):
        with self.s:
            info = self.s.up("cockroachdb", over_limit=True)
        self.assertEqual((info["host"], info["port"], info["user"], info["password"]), ("localhost", 26257, "root", ""))

    def test_up_gives_the_password_files_password(self):   # PostgreSQL, MySQL, SQL Server: lfc_user's file
        pw = os.path.join(self.tmp, "lfc_user.pw")
        with open(pw, "w") as f:
            f.write("Lfc0Aa1\n")
        rec = {"engine": "postgres", "sql": ["cat"], "database": "{}", "ready": "true", "files": self.files,
               "login": {"host": "localhost", "port": 5432, "user": "lfc_user", "password_file": pw}}
        with open(os.path.join(self.tmp, "slots", "postgres.json"), "w") as f:
            json.dump(rec, f)
        with classic_slot.ClassicSlot(None, "1224-x", "postgres", shell=Shell(self.tmp)) as s:
            info = s.up("postgres", over_limit=True)
        self.assertEqual((info["user"], info["password"]), ("lfc_user", "Lfc0Aa1"))
        self.assertNotIn("password_file", info)

    def test_up_refused_when_not_answering_or_another_engine(self):
        with open(os.path.join(self.tmp, "slots", "cockroachdb.json")) as f:
            rec = json.load(f)
        rec["ready"] = "false"
        with open(os.path.join(self.tmp, "slots", "cockroachdb.json"), "w") as f:
            json.dump(rec, f)
        with self.s:
            with self.assertRaisesRegex(RuntimeError, "not answering"):
                self.s.up("cockroachdb")
            with self.assertRaisesRegex(RuntimeError, "not postgres"):
                self.s.up("postgres")

    def test_files_path_ls_rm_in_the_volume(self):
        with self.s:
            d = self.s.files_path("cdf-run")
            self.assertEqual(d, os.path.join(self.files, "cdf-run"))
            for i, rel in enumerate(("orders/a.ndjson", "_snapshot/orders/p.parquet", "orders/b.RESOLVED")):
                p = os.path.join(d, rel)
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, "w") as f:
                    f.write("x" * (i + 1))
                os.utime(p, ns=(time.time_ns(), 1_000_000_000 * (i + 1)))
            got = self.s.files_ls("cdf-run")
            self.assertEqual([(r, n) for r, n, _ in got], [("orders/a.ndjson", 1), ("_snapshot/orders/p.parquet", 2),
                                                           ("orders/b.RESOLVED", 3)])
            self.assertEqual(self.s.files_rm("cdf-run"), "removed cdf-run")
            self.assertFalse(os.path.exists(d))
            self.assertEqual(self.s.files_ls("cdf-run"), [])

    def test_bad_folder_no_get_no_container(self):
        with self.s:
            with self.assertRaises(Fail):
                self.s.files_ls("../x")   # a word: refused before the driver
            with self.assertRaisesRegex(RuntimeError, "bad folder"):
                self.s.files_ls("..")
            with self.assertRaises(Fail):
                self.s.files_get("cdf-run", ["a"])
            with self.assertRaises(Fail):
                self.s.container("ls", "k", "me")

    def test_relay_of_it_lists_in_place(self):
        with self.s:
            d = self.s.files_path("cdf-run")
            for i, rel in enumerate(("orders/a", "items/a", "orders/b")):
                p = os.path.join(d, rel)
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, "w") as f:
                    f.write("x" * 10)
                os.utime(p, ns=(time.time_ns(), 1_000_000_000 * (i + 1)))
            put = []
            r = relay.from_slot(self.s, "cdf-run", lambda p, data: put.append(p))
            self.assertIsInstance(r, relay.InPlace)
            seen = []
            self.assertEqual(sorted(r.once(then=seen.append)), ["items/a", "orders/a", "orders/b"])
            self.assertEqual(put, [])   # nothing copied
            self.assertEqual(r.lanes["orders"]["files"], 2)
            self.assertEqual(r.lanes["orders"]["bytes"], 20)
            self.assertEqual(r.lanes["orders"]["put_s"], 0.0)
            self.assertEqual(r.once(), [])   # each file once
            self.assertEqual(len(seen), 1)

    def test_driver_main_usage(self):
        self.assertEqual(driver_slot.main([], home=os.path.join(self.tmp, "slots")), 2)
        self.assertEqual(driver_slot.main(["sql"], home=os.path.join(self.tmp, "slots")), 2)
        self.assertEqual(driver_slot.main(["files", "nope", "ls", "x"], home=os.path.join(self.tmp, "slots")), 2)


if __name__ == "__main__":
    unittest.main()
