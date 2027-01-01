"""zerobus_debezium.modes offline: --rounds 0's checks, --phase's steps, --mix's model, --round-hook's hook.

    python -m pytest skills/zerobus-debezium-test/tests/test_modes.py
"""
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import modes, settings, vm  # noqa: E402


def parse(*args):
    return settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--silver", "merge", *args])


TABLES = [{"name": "customers", "columns": [{"name": "id", "type": "integer", "primary_key": True},
                                            {"name": "Name", "type": "string"}]},
          {"name": "visits", "columns": [{"name": "page", "type": "string"}]}]


class Steps(unittest.TestCase):
    def test_what_each_mode_runs(self):
        self.assertEqual(modes.steps(parse()), {"source_only": False, "snapshot": True, "round1": True, "rounds": True,
                                                "gold": True, "scale": False, "producers": False, "app": False})
        p0 = modes.steps(parse("--phase", "0", "--source-master", "m"))   # the source (its master) only
        self.assertEqual([k for k, x in p0.items() if x], ["source_only"])
        self.assertEqual([k for k, x in modes.steps(parse("--phase", "0", "--rounds", "0", "--source-master", "m"))
                          .items() if x], ["source_only"])
        p1 = modes.steps(parse("--phase", "1"))
        self.assertEqual([k for k, x in p1.items() if x], ["round1"])   # bronze: round 1's changes in the log
        p2 = modes.steps(parse("--phase", "2"))
        self.assertTrue(p2["rounds"] and not p2["gold"])
        r0 = modes.steps(parse("--rounds", "0"))   # phase 2 at most
        self.assertEqual([k for k, x in r0.items() if x], ["snapshot", "scale", "producers"])
        self.assertEqual([k for k, x in modes.steps(parse("--rounds", "0", "--phase", "1")).items() if x],
                         ["producers"])

    def test_vm_runs_them(self):
        for args in (("--rounds", "0"), ("--phase", "1"), ("--phase", "2"), ("--mix", "20"),
                     ("--round-hook", "x:y")):
            self.assertEqual(vm.refuse(parse("--engine", "cockroachdb", *args)), "", args)
        self.assertEqual(vm.refuse(parse("--engine", "cockroachdb", "--plan", "p.yaml")), "")   # vm_app.py
        self.assertIn("--plan with --silver merge",
                      vm.refuse(settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--plan", "p.yaml"])))
        mautic = parse("--engine", "mysql", "--app", "mautic", "--snap", "remote_query")
        self.assertEqual((vm.refuse(mautic), mautic.rounds, mautic.plan), ("", "app", "auto"))
        self.assertEqual([k for k, x in modes.steps(mautic).items() if x], ["snapshot", "app"])
        self.assertEqual(parse("--mix", "20").model, "mix20")


class Hook(unittest.TestCase):
    def test_a_function(self):
        self.assertIs(modes.hook_of("os.path:join"), os.path.join)
        self.assertIsNone(modes.hook_of(None))
        with self.assertRaises(ValueError):
            modes.hook_of("os.path:sep")   # not a function

    def test_a_command_with_round_catalog_schema(self):
        fn = modes.hook_of('echo "$ROUND $CATALOG $SCHEMA"; exit 3')
        self.assertEqual(fn(2, "cat", "sch"), "exit 3: 2 cat sch")
        self.assertEqual(fn.__name__, "ROUND_HOOK")


class Models(unittest.TestCase):
    def test_mix(self):
        with tempfile.TemporaryDirectory() as w:
            with open(modes.mix_model(30, w)) as f:
                t = yaml.safe_load(f)["tables"]
            self.assertEqual(len(t), 30)
            self.assertTrue(t[0]["name"].startswith("tpcb001_"))
            text = yaml.safe_dump(t)   # shape.py's {rows:<table>} names the copy
            self.assertIn("{rows:tpcb001_teller}", text)
            self.assertNotIn("{rows:teller}", text)

    def test_no_boolean_on_oracle_and_db2(self):
        with tempfile.TemporaryDirectory() as w:
            m = os.path.join(w, "m.yaml")
            with open(m, "w") as f:
                yaml.safe_dump({"tables": [{"name": "t", "columns": [{"name": "a", "type": "boolean"}]}]}, f)
            out, k = modes.no_boolean(m, os.path.join(w, "o.yaml"))
            with open(out) as f:
                c = yaml.safe_load(f)["tables"][0]["columns"][0]
            self.assertEqual((k, c["type"], c["generation"]), (1, "smallint", {"values": [0, 1]}))
            self.assertEqual(modes.no_boolean(out, os.path.join(w, "p.yaml")), (out, 0))   # none left: itself


class Scale(unittest.TestCase):
    def fake(self, w, have, counts):
        claims = []
        v = SimpleNamespace(s=SimpleNamespace(catalog="c", nsrc=1), n=SimpleNamespace(schema="s"), T="`c`.s",
                            hs="_history", dbs=[SimpleNamespace(i=1)], destp={1: "crdb1.public"})
        v.claim = lambda name, ok, text: claims.append((name, ok, text)) or ok
        v.read = lambda name: counts
        v.q = lambda sql: have if "information_schema" in sql else [
            (t, "crdb1.public", n) for t, n in (("customers", 3), ("customers_history", 3), ("visits", 2))
            if f"'{t}'" in sql]
        return v, claims

    def test_every_table(self):
        have = [("customers", "_source,id,name"), ("customers_history", "__end_at,__start_at,_source,id,name"),
                ("visits", "_source,page")]
        with tempfile.TemporaryDirectory() as w:
            v, claims = self.fake(w, have, "customers\t3\nvisits\t2\n")
            modes.every_table(v, TABLES)
            self.assertEqual([(n, ok) for n, ok, _ in claims], [("silver-tables", True), ("silver-rows", True)])
            v, claims = self.fake(w, have[:2], "customers\t3\nvisits\t5\n")
            modes.every_table(v, TABLES)
            self.assertIn("missing visits", claims[0][2])
            self.assertIn("visits from crdb1.public: 2 of 5", claims[1][2])

    def test_engine_states(self):
        log = ('{"timestamp":"2026-12-01T10:00:01.5Z","message":"Engine state has changed from \'CREATING_TASKS\' '
               'to \'STARTING_TASKS\'"}\n{"timestamp":"2026-12-01T10:00:09Z","message":"Engine state has changed '
               'from \'STARTING_TASKS\' to \'POLLING_TASKS\'"}\n')
        self.assertEqual(modes.engine_states(log), {"STARTING_TASKS": "10:00:01", "POLLING_TASKS": "10:00:09"})


if __name__ == "__main__":
    unittest.main()
