"""zerobus_debezium.vm offline: what it refuses, the checks' schema.tsv, and the producer's secret step.

    python -m pytest skills/zerobus-debezium-test/tests/test_vm.py
"""
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import settings, vm  # noqa: E402
from lfc_change_source.producer import DebeziumServer, Spec  # noqa: E402


def parse(*args):
    return settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", *args])


class Refuse(unittest.TestCase):
    def test_crdb_merge_runs(self):
        self.assertEqual(vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge")), "")

    def test_other_engines_and_modes_go_to_the_shell(self):
        self.assertIn("cockroachdb only", vm.refuse(parse("--engine", "postgres", "--silver", "merge")))
        self.assertIn("--silver merge", vm.refuse(parse("--engine", "cockroachdb")))
        self.assertIn("ROUNDS=0", vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge", "--pipes", "2")))


class TsvOf(unittest.TestCase):
    def test_types_and_keys(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write("tables:\n- name: t\n  columns:\n  - {name: id, type: long, primary_key: true}\n"
                    "  - {name: amount, type: decimal, precision: 12, scale: 2}\n  - {name: note, type: varchar}\n")
        self.assertEqual(vm.tsv_of(f.name), "t\t1\tid\tBIGINT\t1\nt\t2\tamount\tDECIMAL(12,2)\t0\nt\t3\tnote\tSTRING\t0\n")
        os.unlink(f.name)


class Secrets(unittest.TestCase):
    def test_secret_replaced_on_the_host_and_ready_line(self):
        calls = []

        def run(cmd, input=None):
            calls.append(cmd)
            if cmd.startswith("cat /t"):
                return ("debezium.source.table.include.list=public.a\ndebezium.sink.zerobus.table=c.s.l\n"
                        "debezium.sink.zerobus.client.secret=@ZB_SECRET@\n")
            if "logs" in cmd:
                return "POLLING_TASKS\n"
            return ""
        d = DebeziumServer(Spec("dbz1", "c.s.l", ("public.a",)), run, "/h", "/t", "img", "net", podman="podman",
                           sleep=lambda s: None, ready="POLLING_TASKS", secrets={"@ZB_SECRET@": "/h/zb.secret"})
        d.start()
        sed = next(c for c in calls if "sed -i" in c)
        self.assertIn("$(cat /h/zb.secret)", sed)
        self.assertIn("s|@ZB_SECRET@|$v|g", sed)
        self.assertLess(calls.index(sed), next(k for k, c in enumerate(calls) if " run -d " in c))
        with self.assertRaises(ValueError):
            DebeziumServer(Spec("d", "c.s.l", ("public.a",)), run, "/h", "/t", "i", "n", sleep=lambda s: None,
                           secrets={"bad": "/x"}).start()


if __name__ == "__main__":
    unittest.main()
