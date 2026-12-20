"""zerobus_debezium.settings offline: each engine's defaults, and the settings a run refuses before it creates anything.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_settings.py
"""
import os
import sys
import tempfile
import unittest
import unittest.mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import settings, snaps  # noqa: E402

BASE = ["--catalog", "c", "--vm-ip", "203.0.113.10"]


def parse(*args):
    return settings.parse([*BASE, *args])


class Defaults(unittest.TestCase):
    def test_each_engine_gets_its_defaults(self):
        s = parse()
        self.assertEqual((s.engine, s.rounds, s.sink, s.schema_via), ("cockroachdb", "5", "zerobus", "connection"))
        self.assertTrue(s.drop_fields.endswith(",source"))
        self.assertEqual(s.src_image, "docker.io/cockroachdb/cockroach:v25.4.13")   # lfc_vm.engines' image
        ms = parse("--engine", "sqlserver")
        self.assertEqual((ms.rounds, ms.schema_via, ms.drop_fields), ("3", "connection", settings.DROP_FIELDS))
        self.assertEqual(parse("--engine", "db2").schema_via, "volume")   # no UC connection type reads it: the model
        rq = parse("--engine", "sqlserver", "--silver", "merge", "--snap", "remote_query")   # python -m ...vm's
        self.assertEqual((rq.schema_via, rq.before, settings.check(rq)), ("connection", True, ""))
        self.assertNotIn("before", rq.drop_fields.split(","))
        self.assertEqual(parse("--engine", "yugabytedb").sink, "kafka")
        self.assertIn("debezium-server-ifx", parse("--engine", "informix").dbz_image)
        self.assertEqual(parse("--lima", "l", "--engine", "postgres").schema_via, "volume")

    def test_given_flags_win_and_modes_set_what_follows(self):
        self.assertEqual(parse("--engine", "postgres", "--rounds", "3").rounds, "3")
        self.assertEqual(parse("--rounds", "0").phase, 2)   # no rounds: no gold
        app = parse("--engine", "mysql", "--app", "mautic")
        self.assertEqual((app.rounds, app.model, app.plan), ("app", "mautic", "auto"))
        self.assertEqual(parse("--mix", "40").model, "mix40")
        self.assertTrue(parse("--keep").keep)
        self.assertFalse(parse("--no-plan-change").plan_change)


    def test_the_catalog_is_optional(self):   # "": vm.main uses the workspace's default (lfc_rest.target_catalog)
        self.assertEqual(settings.parse(["--vm-ip", "203.0.113.10"]).catalog, "")
        self.assertEqual(parse().catalog, "c")


class ChangesWait(unittest.TestCase):
    def test_the_wait_grows_with_the_sources(self):
        def w(*a):
            return settings.changes_wait(settings.parse(["--vm-ip", "203.0.113.10", *a]))
        self.assertEqual((w(), w("--nsrc", "10"), w("--nsrc", "100"), w("--nsrc", "200")), (180, 180, 600, 1200))
        self.assertEqual(w("--nsrc", "100", "--wait-per-source", "0"), 180)     # the fixed wait alone
        self.assertEqual(w("--nsrc", "2", "--wait", "900"), 900)


class Refusals(unittest.TestCase):
    def test_dropped_modes_are_named(self):
        for flag, value in (("--bronze", "per-table"), ("--bronze", "fanout"),
                            ("--on-drift", "fail"), ("--fks", "0")):
            why = settings.check(parse(flag, value))
            self.assertIn("dropped", why, flag)
            self.assertIn(value, why, flag)

    def test_phases(self):
        self.assertEqual(settings.check(parse("--phase", "1")), "")
        self.assertIn("PHASE", settings.check(parse("--phase", "4")))

    def test_qbc_is_every_query_based_engine_and_a_replay_read(self):   # zerobus_debezium.vm's: after round 1
        self.assertEqual(settings.check(parse("--snap", "qbc")), "")   # CockroachDB as PostgreSQL
        self.assertIn("SNAP=qbc: db2: no query-based connector", settings.check(parse("--engine", "db2", "--snap", "qbc")))
        for e in ("postgres", "mysql", "sqlserver", "oracle"):
            s = parse("--engine", e, "--snap", "qbc")
            self.assertEqual((settings.check(s), s.before), ("", True), e)
        self.assertEqual(parse("--engine", "postgres", "--snap", "qbc").schema_via, "connection")

    def test_the_shells_combinations(self):
        refused = [
            [],                                                          # (no VM: below, without BASE's)
            ["--model", "TPC-H"],
            ["--nsrc", "0"],
            ["--app", "mautic"],                                         # not on mysql
            ["--rounds", "4"],
            ["--pipes", "2"],                                            # ROUNDS=0 only
            ["--split", "--rounds", "0", "--pipes", "2"],                # SILVER=merge only
            ["--engine", "oracle", "--rounds", "5"],
            ["--engine", "yugabytedb", "--dbz-shards", "2"],
            ["--sink", "kafka", "--dbz-shards", "2"],
            ["--engine", "postgres", "--schema-via", "volume"],
            ["--sp-client-id", "app", "--sp-secret-file", "/nonexistent"],
            ["--placement", "/nonexistent"],
        ]
        self.assertIn("Lima", settings.check(settings.parse(["--catalog", "c", "--lima", "l", "--engine", "postgres"])))
        self.assertTrue(settings.check(settings.parse(["--catalog", "c"])))
        for args in refused[1:]:
            self.assertTrue(settings.check(parse(*args)), args)
        self.assertEqual(settings.check(parse("--engine", "sqlserver", "--rounds", "5")), "")   # a new capture instance

    def test_what_has_a_recorded_run_passes(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
            for args in ([], ["--engine", "postgres", "--rounds", "5"], ["--silver", "merge"],
                         ["--silver", "merge", "--rounds", "0", "--pipes", "4", "--split"],
                         ["--silver", "merge", "--pipes", "2", "--split"],   # the vm's rounds, a schema a shard
                         ["--pipes", "2", "--split"],                        # SILVER=pipeline: a pipeline a shard
                         ["--dbz-shards", "4", "--rounds", "0"], ["--engine", "mysql", "--app", "mautic"],
                         ["--engine", "db2"], ["--engine", "yugabytedb"], ["--placement", f.name],
                         ["--sp-client-id", "app", "--sp-secret-file", f.name]):
                self.assertEqual(settings.check(parse(*args)), "", args)

    def test_main_exits_2_on_a_refusal(self):
        with unittest.mock.patch("sys.stderr"):
            self.assertEqual(settings.main([*BASE, "--engine", "db2", "--snap", "qbc"]), 2)   # (no query-based read)


class OneRuleSet(unittest.TestCase):
    """--snap's rules for every entry point: the snapshot registry's engines, then what each entry point wired."""

    def test_every_wired_name_is_a_registry_method(self):
        from lfc_change_source import snapshot
        for entry, wired in snaps.WIRED.items():
            for snap, engines_ in wired.items():
                self.assertIn(snaps.SNAP_METHOD[snap], snapshot.METHODS, (entry, snap))
                self.assertTrue(set(engines_) <= set(snapshot.ENGINES), (entry, snap))

    def test_defaults_are_taken_where_they_are_wired(self):
        for e in settings.ENGINES:
            self.assertEqual(snaps.refused("vm", snaps.default_snap("vm", e), e), "", e)
        self.assertEqual({e: snaps.default_snap("vm", e) for e in ("cockroachdb", "mysql", "db2", "informix")},
                         {"cockroachdb": "files", "mysql": "remote_query", "db2": "files", "informix": "files"})
        self.assertEqual([snaps.default_snap("workspace", e) for e in ("postgres", "db2", "cockroachdb")],
                         ["qbc", "jdbc", "qbc"])   # the registry's default (CockroachDB's qbc: as PostgreSQL)
        self.assertIn("workspace takes qbc, jdbc, remote_query", snaps.refused("workspace", "files", "cockroachdb"))

    def test_one_policy_builder_names_the_registry_method(self):
        p = snaps.policy("cockroachdb", "files", "`c`.`s`.`cdc_log`", history="all")
        self.assertEqual((p.engine, p.snapshot_method, p.history), ("cockroachdb", "volume", "all"))
        from lfc_routing import routing
        self.assertEqual(routing.log_for("t", 0, 0.0, p).snapshot_by, "volume")
        self.assertEqual(snaps.policy("postgres", "qbc", "l").snapshot_method, "qbc")


if __name__ == "__main__":
    unittest.main()
