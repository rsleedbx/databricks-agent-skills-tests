"""The snapshots of a source on a classic cluster's driver, offline: Debezium's own (snapshot.mode=initial, an empty
snapshot table at the log's start), spark.read.jdbc to localhost on that cluster (its Python, the password read on the
driver), Debezium Server on an existing cluster (jobs.submit), and its HTTP port a free one.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_classic_snap.py
"""
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import route  # noqa: E402,F401  (first: it puts the sibling skills on the path)
from lfc_change_source import jobs  # noqa: E402
from zerobus_debezium import classic_snap, engines  # noqa: E402

COLS = {"customers": [{"name": "id", "type": "INT", "pk": True, "default": ""},
                      {"name": "name", "type": "CHAR", "pk": False, "default": ""}]}


class Wh:
    def __init__(self):
        self.sqls = []

    def sql(self, q):
        self.sqls.append(q)


def fake_route():
    return types.SimpleNamespace(wh=Wh(), catalog="c", names={"snap": "s_snap"}, columns_read=lambda ts: COLS,
                                 e=types.SimpleNamespace(name="postgres"))


class LogSnapshot(unittest.TestCase):
    def test_an_empty_table_each_at_the_logs_start(self):
        r = fake_route()
        got = classic_snap.log_snapshot(r)({"customers": "p.lfc.customers"})
        self.assertEqual(got["tables"], {"customers": "`c`.`s_snap`.`customers`"})
        self.assertEqual((got["rows"], got["at"]), ({"customers": 0}, {"customers": None}))
        self.assertIn("CREATE OR REPLACE TABLE `c`.`s_snap`.`customers` (`id` INT, `name` STRING)", r.wh.sqls[-1])


class JdbcSnapshot(unittest.TestCase):
    def test_the_password_read_on_the_driver_and_cast_to_the_sources_types(self):
        code = classic_snap.read_code("jdbc:postgresql://localhost:5432/lfc", "", "lfc_user",
                                      "/local_disk0/lfc/postgres/lfc_user.pw",
                                      [("lfc.customers", "`c`.`s`.`customers`", [("id", "INT")])])
        self.assertIn("open('/local_disk0/lfc/postgres/lfc_user.pw')", code)
        self.assertIn("CAST(`{c}` AS {t})", code)
        compile(code, "read_code", "exec")
        none = classic_snap.read_code("u", "", "root", "", [])
        self.assertIn("if '' else ''", none)   # CockroachDB's insecure node: no password file
        compile(none, "read_code", "exec")

    def test_mysql_through_mariadbs_driver(self):
        self.assertEqual(classic_snap.JDBC_DRIVER["mysql"], "org.mariadb.jdbc.Driver")
        self.assertIn("localhost", classic_snap.JDBC_URL["sqlserver"].format(port=1433, db="lfc"))


class OnTheSourcesCluster(unittest.TestCase):
    def test_an_existing_cluster_by_id(self):
        sent = []
        api = types.SimpleNamespace(post=lambda path, body: sent.append(body) or {"run_id": 7})
        self.assertEqual(jobs.submit(api, "n", "/nb", {"a": 1}, cluster="1227-x"), 7)
        self.assertEqual(sent[0]["tasks"][0]["existing_cluster_id"], "1227-x")
        self.assertNotIn("new_cluster", sent[0]["tasks"][0])

    def test_debeziums_own_snapshot_and_a_free_http_port(self):
        conn = {"host": "localhost", "port": 5432, "user": "lfc_user", "password": "x", "snapshot_mode": "initial"}
        p = engines.get("postgres").source_properties(conn, "/tmp/f", "dbz-postgres-pg")
        self.assertEqual(p["debezium.source.snapshot.mode"], "initial")
        conn.pop("snapshot_mode")
        p = engines.get("postgres").source_properties(conn, "/tmp/f", "dbz-postgres-pg")
        self.assertEqual(p["debezium.source.snapshot.mode"], "no_data")
        self.assertGreater(engines.free_port(), 0)


    def test_zerobus_signs_in_at_the_workspaces_own_url(self):
        from zerobus_debezium import workspace_server
        conf = types.SimpleNamespace(get=lambda k, d=None: "adb-1.2.azuredatabricks.net")
        self.assertEqual(workspace_server.workspace_url(types.SimpleNamespace(conf=conf),
                                                        "https://centralus-c2.azuredatabricks.net"),
                         "https://adb-1.2.azuredatabricks.net")
        none = types.SimpleNamespace(conf=types.SimpleNamespace(get=lambda k, d=None: None))
        self.assertEqual(workspace_server.workspace_url(none, "https://adb-9.azuredatabricks.net/"),
                         "https://adb-9.azuredatabricks.net")


if __name__ == "__main__":
    unittest.main()
