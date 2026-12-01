"""zerobus_debezium.names offline: the names a run makes are the ones it always made, and sweep's patterns match every
one of them (shards, PIPES, SPLIT, merge jobs and snapshot schemas too, which the shell's sweep missed).

    python3 -m unittest skills/zerobus-debezium-test/tests/test_names.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import names  # noqa: E402

E = 1764400000


class Names(unittest.TestCase):
    def setUp(self):
        self.n = names.of("rlee", "postgres", "tpch", E)

    def test_the_names_the_shell_made(self):   # (the network and host folder now with the prefix too)
        n = self.n
        self.assertEqual(n.schema, f"rlee_pg_tpch_dbz_{E}")
        self.assertEqual((n.network, n.source, n.host_dir),
                         (f"rlee-pg-dbz-{E}", f"rlee-pg-{E}", f"/tmp/dbz-rlee-pg-{E}"))
        self.assertEqual((n.producer(), n.producer(2), n.producer(1, shard=3)),
                         (f"rlee-debezium-{E}", f"rlee-debezium2-{E}", f"rlee-debezium-{E}-s3"))
        self.assertEqual(n.pipeline(), f"rlee-pg-tpch-dbz-silver-{E}")
        self.assertEqual(n.merge_job(2, group="hot"), f"rlee-pg-tpch-dbz-silver-{E}-merge-hot-p2")
        self.assertEqual((n.connection, n.principal), (f"rlee-pg-dbz-{E}", f"rlee-zerobus-dbz-{E}"))
        self.assertEqual(n.folder("r.lee@example.com"), f"/Users/r.lee@example.com/pg_dbz_{E}")
        self.assertEqual(names.of("rlee", "cockroachdb", "shop", E).source, f"rlee-crdb-{E}")

    def test_prefix_from_the_user(self):
        self.assertEqual(names.prefix_of("Robert.Lee-X@example.com"), "robertleex")

    def test_sweep_patterns_match_every_name(self):
        n, p = self.n, names.patterns("rlee")
        made = {
            "container": [n.source, n.client, n.producer(), n.producer(3), n.producer(1, shard=7),
                          n.app_web("mautic", 2)],
            "network": [n.network], "host_dir": [n.host_dir],
            "schema": [n.schema, n.snapshot_schema(2), n.split_schema(5), n.silver_schema(1), n.silver_schema(2, 3)],
            "principal": [n.principal], "connection": [n.connection], "folder": [n.folder("me@example.com")],
            "pipeline": [n.pipeline(), n.pipeline(3), n.silver_pipeline(1), n.silver_pipeline(2, 1)],
            "job": [n.merge_job(), n.merge_job(1), n.merge_job(group="g_1"), n.merge_job(0, "hot"), n.fanout_job],
        }
        for kind, got in made.items():
            for name in got:
                self.assertRegex(name, p[kind], kind)

    def test_patterns_leave_others_alone(self):
        p = names.patterns("rlee")
        self.assertNotRegex(f"other-pg-{E}", p["container"])
        self.assertNotRegex("rlee-pg-123", p["container"])                  # no epoch
        self.assertNotRegex(f"rlee_pg_tpch_dbz_{E}_x", p["schema"])
        self.assertNotRegex(names.of("other", "postgres", "tpch", E).network, p["network"])   # another user's run
        self.assertNotRegex(names.of("other", "postgres", "tpch", E).host_dir, p["host_dir"])


if __name__ == "__main__":
    unittest.main()
