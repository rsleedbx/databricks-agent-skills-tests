"""zerobus_debezium.vm_app offline: --plan in silver's terms (history, append), the digests' targets, the plan edit's
diff, and the collector's rows.

    python -m pytest skills/zerobus-debezium-test/tests/test_vm_app.py
"""
import os
import sys
import tempfile
import unittest

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, HERE)

from test_vm import fake_vm, set_sources  # noqa: E402
from zerobus_debezium import modes, vm, vm_app  # noqa: E402
from lfc_log_silver import flowthrough  # noqa: E402
from zerobus_debezium import change_sources, harness_run, routing_policy, silver_build  # noqa: E402
from zerobus_debezium import settings  # noqa: E402

PLAN = {"tables": {"customers": {"role": "dimension", "silver": ["scd1"]},
                   "notes": {"role": "log", "silver": ["append"]}}}


def planned(w, plan=PLAN):
    v, seen = fake_vm(w, engine="mysql", args=("--snap", "remote_query"))
    set_sources(v)
    v.keyed, v.vol, ups = {"customers"}, "/Volumes/c/s/v", []
    v.write = lambda n, t: open(os.path.join(w, n), "w").write(t)
    v.upload = lambda p, d: ups.append(p)
    v.write("_plan.yaml", yaml.safe_dump(plan))
    vm_app.use_plan(v, plan)
    return v, seen, ups


class Plan(unittest.TestCase):
    def test_in_silver_terms(self):
        with tempfile.TemporaryDirectory() as w:
            v, _, ups = planned(w)
            self.assertEqual((v.hist, v.appended, ups), (set(), {"notes"}, ["/Volumes/c/s/v/_plan.yaml"]))
            self.assertEqual(routing_policy.policy(v, change_sources.sources(v, 1)).history, [])   # customers: scd1 alone, no history
            notes = change_sources.sources(v, 1)["notes"]
            self.assertEqual((notes.keys, notes.before), ([], False))   # append: no key, no before images
            self.assertTrue(change_sources.sources(v, 1)["customers"].before)

    def test_a_table_the_plan_doesnt_name_keeps_its_history(self):
        with tempfile.TemporaryDirectory() as w:
            v, _, _ = planned(w, {"tables": {"notes": {"silver": ["append"]}}})
            self.assertEqual(v.hist, {"customers"})
            self.assertEqual(routing_policy.policy(v, change_sources.sources(v, 1)).history, ["customers"])

    def test_views_only_for_history_it_keeps(self):
        with tempfile.TemporaryDirectory() as w:
            v, seen, _ = planned(w)
            silver_build.union_views(v)
            self.assertFalse(any("customers_history" in q for q in seen))
            self.assertEqual(sum("CREATE OR REPLACE VIEW" in q for q in seen), 2)
            self.assertNotIn("customers_history", modes.want(harness_run.schema_tables(v), "_history", v.hist))

    def test_targets(self):
        got = vm_app.targets({"a": {"silver": ["scd1", "scd2"]}, "b": {"silver": ["append"]}}, ["a", "b", "c"],
                          {"a", "c"}, "_history")
        self.assertEqual(got, [("a", "a", "scd1"), ("a", "a_history", "scd2"), ("b", "b", "append"),
                               ("c", "c", "scd1"), ("c", "c_history", "scd2")])

    def test_refused(self):
        from zerobus_debezium import settings
        base = ["--catalog", "c", "--vm-ip", "203.0.113.10"]
        self.assertIn("--plan with --silver merge", vm.refuse(settings.parse([*base, "--plan", "p.yaml"])))
        self.assertIn("APP: mautic on mysql", settings.check(settings.parse([*base, "--app", "mautic"])))
        app_ = [*base, "--engine", "mysql", "--app", "mautic"]
        self.assertEqual(vm.refuse(settings.parse([*app_, "--snap", "remote_query", "--silver", "merge"])), "")
        for more in (("--snap", "files", "--silver", "merge", "--schema-via", "connection"),
                     ("--snap", "remote_query", "--plan", "none")):   # files; pipeline (the default silver)
            self.assertIn("--app with --silver merge and --snap remote_query", vm.refuse(settings.parse([*app_, *more])))


class FkActions(unittest.TestCase):
    def test_mysql_children_derive_their_parents_deletes(self):
        from lfc_log_silver import fk
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, engine="mysql", args=("--snap", "remote_query"))
            set_sources(v)
            v.keyed, v.extra, v.fk_mode = {"customers"}, {1: {}}, "apply"
            with open(os.path.join(w, "schema.yaml")) as f:
                keyless = f.read()
            with open(os.path.join(w, "schema.yaml"), "w") as f:   # notes with a key
                f.write(keyless.replace("  - {name: text, type: string}\n",
                                        "  - {name: nid, type: long, primary_key: true}\n  - {name: text, type: string}\n"))
            v.model_tables = [{"name": "customers", "columns": []},
                              {"name": "notes", "columns": [], "fk_constraints": [
                                  {"columns": ["cid"], "parent_table": "customers", "parent_columns": ["id"],
                                   "on_delete": "CASCADE"}, {"columns": ["x"], "parent_table": "customers",
                                                             "parent_columns": ["id"]}]}]
            got = change_sources.with_fk_actions(v, 1, change_sources.sources(v, 1))
            self.assertIsInstance(got["notes"], fk.WithFkActions)
            self.assertEqual([e["cols"] for e in got["notes"].edges], [["cid"]])   # only the key that acts
            from lfc_log_silver import silver
            self.assertEqual(silver.method_of(got["notes"], "shared"), ("merge", False))   # never in a group
            self.assertNotIsInstance(got["customers"], fk.WithFkActions)
            from unittest import mock
            ck = {"notes": ({"checkpoint": {"snapshot_table": "`c`.`ck`.`notes`", "kind": "binlog", "position": "77"}},
                            0, 0.0)}
            v.last_to = {1: None}   # after a round: its checkpoint is where the child's versions start
            with mock.patch.object(flowthrough, "load", return_value=ck):
                at = change_sources.with_fk_actions(v, 1, change_sources.sources(v, 1))["notes"]
            self.assertEqual((at._snapshot_sql, at._position.value), ("SELECT * FROM `c`.`ck`.`notes`", "77"))
            del v.last_to
            with open(os.path.join(w, "schema.yaml"), "w") as f:
                f.write(keyless)
            self.assertNotIsInstance(change_sources.with_fk_actions(v, 1, change_sources.sources(v, 1))["notes"], fk.WithFkActions)   # no key
            v.appended = {"notes"}   # appended: its inserts, nothing derived
            self.assertNotIsInstance(change_sources.with_fk_actions(v, 1, change_sources.sources(v, 1))["notes"], fk.WithFkActions)
            v.appended = set()
            v.fk_mode = "logged"   # MySQL 9.6 on: in the binlog, nothing derived
            self.assertIs(change_sources.with_fk_actions(v, 1, {"a": 1})["a"], 1)
            v.fk_mode = None   # the other engines log them
            self.assertIs(change_sources.with_fk_actions(v, 1, {"a": 1})["a"], 1)

    def test_mode_by_version(self):   # the shell's rule: MariaDB or MySQL through 9.5 apply; 9.6 on ask the server
        self.assertEqual(change_sources.fk_mode("8.4.3"), "apply")
        self.assertEqual(change_sources.fk_mode("10.11.6-MariaDB"), "apply")
        self.assertEqual(change_sources.fk_mode("9.5.0"), "apply")
        self.assertEqual(change_sources.fk_mode("9.6.0", lambda: "0"), "logged")
        self.assertEqual(change_sources.fk_mode("9.6.0", lambda: "1"), "apply")   # innodb_native_foreign_keys=ON
        self.assertEqual(change_sources.fk_mode("8.4.3", given="logged"), "logged")   # --fk-actions wins

    def test_flag(self):
        my = ["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", "mysql"]
        self.assertEqual(settings.check(settings.parse([*my, "--fk-actions", "logged"])), "")
        self.assertIn("FK_ACTIONS", settings.check(settings.parse([*my, "--fk-actions", "maybe"])))
        self.assertIn("FK_ACTIONS", settings.check(settings.parse(
            ["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", "postgres", "--fk-actions", "apply"])))
        with self.assertRaises(SystemExit):   # the pipeline's own actions: not a flag here (silver derives them)
            settings.parse([*my, "--fk-in-pipeline"])


class Round(unittest.TestCase):
    def fake(self, logged):
        from types import SimpleNamespace
        gt = iter(["g\nuuid:1-10\n", "g\nuuid:1-20\n"])   # the server's GTID after each source's traffic
        claims = []
        v = SimpleNamespace(
            s=SimpleNamespace(app="mautic", wait=0, wait_per_source=0, nsrc=2), dbs=[SimpleNamespace(i=1, database="m1"),
                                                                 SimpleNamespace(i=2, database="m2")],
            destp={1: "mysql1.m1", 2: "mysql2.m2"}, app_ports={1: 18101, 2: 18102}, apps=["w1", "w2"], rd="/r",
            P="podman", log_table="t", log=lambda m: None, use=lambda i: None, observe=lambda *a: None,
            go=lambda cmd, inp=None: "pixel: 20 hits, 0 failed\n", src=lambda q: next(gt),
            q=lambda q: logged if "substring_index" in q else [("create", 5)],   # newest GTIDs; the ops
            claim=lambda name, ok, text: claims.append((name, ok, text)))
        set_sources(v)
        return v, claims

    def test_each_source_waits_for_its_own_last_transaction(self):
        v, claims = self.fake([("mysql1", "10"), ("mysql2", "20")])
        self.assertTrue(vm_app.app_round(v, 1))
        self.assertTrue(claims[0][1])
        v, claims = self.fake([("mysql1", "9"), ("mysql2", "20")])   # source 2 ahead: source 1 is still behind
        self.assertFalse(vm_app.app_round(v, 1))
        self.assertIn("mysql1.m1: the last transaction, GTID 10", claims[0][2])


class Collector(unittest.TestCase):
    def test_rows_null_and_header(self):
        self.assertEqual(vm_app.rows_of("a\tb\nx\tNULL\n\n"), [["x", None]])

    def test_the_plan_edit_is_what_plan_py_diff_says(self):   # the script itself on a plan and schema
        import json
        import subprocess
        with tempfile.TemporaryDirectory() as w:
            schema = {"tables": [{"name": n, "columns": [{"name": "id", "type": "long", "primary_key": True}]}
                                 for n in ("a", "b", "c")]}
            for name, sv in (("before", (["append"], ["scd1", "scd2"], ["scd1"])),
                             ("after", (["scd1"], ["scd1"], ["scd1", "scd2"]))):
                with open(os.path.join(w, f"{name}.yaml"), "w") as f:
                    yaml.safe_dump({"tables": {t: {"silver": x} for t, x in zip("abc", sv)}}, f)
            with open(os.path.join(w, "schema.yaml"), "w") as f:
                yaml.safe_dump(schema, f)
            p = subprocess.run([sys.executable, "-I", os.path.join(vm_app.PLANS, "scripts", "plan.py"), "diff",
                                os.path.join(w, "before.yaml"), os.path.join(w, "after.yaml"), "--schema",
                                os.path.join(w, "schema.yaml"), "--json"], capture_output=True, text=True)
            got = sorted(f"{x['action']} {x['target']}" for x in json.loads(p.stdout)["actions"])
            self.assertEqual(got, ["add c__history", "drop b__history", "rebuild a"])


if __name__ == "__main__":
    unittest.main()
