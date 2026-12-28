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


class Api:
    """The Files API: files {path: bytes}; a missing one raises the SDK's NotFound by name."""

    def __init__(self, files=None):
        self.files = dict(files or {})

    def download(self, path):
        if path not in self.files:
            raise type("NotFound", (Exception,), {})(path)
        return self.files[path]

    def upload(self, path, data, overwrite=True):
        self.files[path] = data


def catalog_doc():
    """A source catalog file's document, as lfc_classic's catalog writes it (lfc_source_catalog's test client)."""
    sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-source-catalog", "tests"))
    from lfc_source_catalog import source_file
    from test_source_file import Client
    return source_file.loads(source_file.dumps(source_file.read(Client(), "postgres", "db1", "app")))


def fake_route(api=None, doc=None):
    claims = []
    return types.SimpleNamespace(wh=Wh(), catalog="c", names={"snap": "s_snap", "name": "dbz-postgres-pg"},
                                 columns_read=lambda ts: COLS, e=types.SimpleNamespace(name="postgres"),
                                 a=types.SimpleNamespace(schema="ctl", volume="debezium", database="lfc", service=""),
                                 api=api or Api(), catalog_file=lambda: doc, before=False, claims=claims,
                                 claim=lambda cid, ok, detail: claims.append((cid, ok, detail)))


class LogSnapshot(unittest.TestCase):
    def test_an_empty_table_each_at_the_logs_start(self):
        r = fake_route()
        got = classic_snap.log_snapshot(r)({"customers": "p.lfc.customers"})
        self.assertEqual(got["tables"], {"customers": "`c`.`s_snap`.`customers`"})
        self.assertEqual((got["rows"], got["at"]), ({"customers": 0}, {"customers": None}))
        self.assertIn("CREATE OR REPLACE TABLE `c`.`s_snap`.`customers` (`id` INT, `name` STRING)", r.wh.sqls[-1])


    def test_writes_the_producer_contract_for_fanin(self):
        import yaml

        from lfc_fanin import fanin
        vol = "/Volumes/c/ctl/debezium"
        other = ('sources:\n  - {prefix: "dbz_mysql_my.lfc", t_ns: 0, database: "lfc", snapshot_shared: false, '
                 'replays_ns: 0, before: false, snapshot_method: transport}\n')
        api = Api({f"{vol}/_sources.yaml": other.encode()})
        r = fake_route(api, catalog_doc())
        classic_snap.log_snapshot(r)({"customers": "dbz_postgres_pg.lfc.customers"})
        self.assertEqual(r.claims[0][:2], ("contract", True))
        got = yaml.safe_load(api.files[f"{vol}/_sources.yaml"])
        self.assertTrue(got["source_key"])
        self.assertEqual([s["prefix"] for s in got["sources"]], ["dbz_mysql_my.lfc", "dbz_postgres_pg.lfc"])
        mine = got["sources"][1]
        self.assertNotIn("snapshot_table", mine)   # silver from the log alone
        self.assertEqual((mine["t_ns"], mine["database"], mine["snapshot_method"]), (0, "lfc", "transport"))
        tables = yaml.safe_load(api.files[f"{vol}/_schema/schema.yaml"])["tables"]
        self.assertTrue(tables and all(t["name"] and t["columns"] for t in tables))

        class W:   # fanin_dbz_zbus's reader over the same files
            files = types.SimpleNamespace(download=lambda p: types.SimpleNamespace(
                contents=types.SimpleNamespace(read=lambda: api.download(p))),
                list_directory_contents=lambda p: [])
        self.assertEqual(set(fanin.dbz_schema(W, vol)), {t["name"] for t in tables})

    def test_no_catalog_file_is_a_failed_claim(self):
        r = fake_route()
        got = classic_snap.log_snapshot(r)({"customers": "p.lfc.customers"})
        self.assertEqual(got["tables"], {"customers": "`c`.`s_snap`.`customers`"})
        self.assertEqual(r.claims[0][:2], ("contract", False))
        self.assertIn("--source-catalog", r.claims[0][2])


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
