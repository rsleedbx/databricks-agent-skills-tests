"""The snapshots of a source on a classic cluster's driver, offline: Debezium's own (snapshot.mode=initial, an empty
snapshot table at the log's start), spark.read.jdbc to localhost on that cluster (its Python, the password read on the
driver), Debezium Server on an existing cluster (jobs.submit), and its HTTP port a free one.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_classic_snap.py
"""
import os
import sys
import types
import unittest
import unittest.mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import route  # noqa: E402,F401  (first: it puts the sibling skills on the path)
for _dep in ("lfc-fanin", "lfc-medallion", "lfc-log-silver"):   # fan-in's reader (TenantsIntoFanin)
    sys.path.insert(0, os.path.join(HERE, "..", "..", _dep, "scripts"))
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


def fake_route(api=None, doc=None, schema=None):
    """doc: the source catalog file's document (its schema document is route.schema_doc's); schema: the schema
    document read through the connection, when there is no file."""
    from lfc_source_catalog import source_file
    claims = []
    if schema is None and doc is not None:
        schema = source_file.documents(doc)[0]
    return types.SimpleNamespace(wh=Wh(), catalog="c", names={"snap": "s_snap", "name": "dbz-postgres-pg"},
                                 columns_read=lambda ts, schema=None: COLS, e=types.SimpleNamespace(name="postgres"),
                                 targets=lambda: [("customers", "dbo", "customers")] + [
                                     (f"t00{i}__customers", f"t00{i}", "customers") for i in (1, 2, 3)],
                                 a=types.SimpleNamespace(schema="ctl", volume="debezium", database="lfc", service=""),
                                 api=api or Api(), catalog_file=lambda: doc, schema_doc=lambda: schema, before=False,
                                 claims=claims, claim=lambda cid, ok, detail: claims.append((cid, ok, detail)))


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


class MultiSchema(unittest.TestCase):
    """Three tenant schemas with the same table names: each destination keyed schema__table, its snapshot named so,
    and the contract lists one prefix a schema (what fan-in stacks by _source)."""
    DESTS = {f"t00{i}__customers": f"dbz_postgres_pg.t00{i}.customers" for i in (1, 2, 3)}

    def test_log_snapshot_one_table_per_tenant_and_a_prefix_each(self):
        api = Api({"/Volumes/c/ctl/debezium/_sources.yaml": b"sources: []\n"})
        r = fake_route(api, catalog_doc())
        got = classic_snap.log_snapshot(r)(self.DESTS)
        self.assertEqual(got["tables"]["t002__customers"], "`c`.`s_snap`.`t002__customers`")
        self.assertEqual(sum("CREATE OR REPLACE TABLE" in q for q in r.wh.sqls), 3)
        self.assertEqual(r.claims[0][:2], ("contract", True))
        import yaml
        prefixes = [s["prefix"] for s in yaml.safe_load(api.files["/Volumes/c/ctl/debezium/_sources.yaml"])["sources"]]
        self.assertEqual(prefixes, ["dbz_postgres_pg.t001", "dbz_postgres_pg.t002", "dbz_postgres_pg.t003"])

    def test_jdbc_reads_each_tenant_table_from_its_own_schema(self):
        import json
        from unittest import mock

        from lfc_change_source import cdc_log
        from zerobus_debezium import route
        seen = {}

        class Shell:
            def __init__(self, api, cid):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def python(self, code, timeout):
                seen["code"] = code
                return "LFC_SNAP " + json.dumps({f"`c`.`s_snap`.`t00{i}__customers`": 0 for i in (1, 2, 3)})

        class Rows(Wh):
            def sql(self, q):
                self.sqls.append(q)
                return types.SimpleNamespace(collect=lambda: [[None]])

        r = fake_route()
        r.wh, r.log, r.seq = Rows(), "c.ctl.cdc_log", next(iter(cdc_log.SEQUENCES))
        r.e = types.SimpleNamespace(name="postgres")
        with mock.patch("lfc_rest.compute.Shell", Shell):
            got = classic_snap.jdbc_snapshot(r, "cid", {"port": 5432, "user": "u"}, "/pw", "lfc")(self.DESTS)
        self.assertEqual(sorted(got["tables"]), ["t001__customers", "t002__customers", "t003__customers"])
        self.assertIn("t002.customers", seen["code"])
        self.assertIn("t003.customers", seen["code"])
        self.assertEqual(got["rows"]["t002__customers"], 0)
        self.assertIsInstance(route.schema_table(self.DESTS["t002__customers"]), tuple)


class SourceNamesNotDestinations(unittest.TestCase):
    """The jdbc read names the source's schema from the route, not the destination's middle part (the database for
    CockroachDB, so p.tpcb.customers reads public.customers)."""

    def test_the_middle_part_of_a_destination_is_not_the_schema(self):
        import json
        from unittest import mock

        from lfc_change_source import cdc_log
        seen = {}

        class Shell:
            def __init__(self, api, cid):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def python(self, code, timeout):
                seen["code"] = code
                return "LFC_SNAP " + json.dumps({"`c`.`s_snap`.`customers`": 0})

        r = fake_route()
        r.targets = lambda: [("customers", "public", "customers")]
        r.e = types.SimpleNamespace(name="cockroachdb")
        class Rows(Wh):
            def sql(self, q):
                self.sqls.append(q)
                return types.SimpleNamespace(collect=lambda: [[None]])

        r.wh, r.log, r.seq = Rows(), "c.ctl.cdc_log", next(iter(cdc_log.SEQUENCES))
        dests = {"customers": "dbz_cockroachdb_cr.tpcb.customers"}
        with mock.patch("lfc_rest.compute.Shell", Shell):
            classic_snap.jdbc_snapshot(r, "cid", {"port": 26257, "user": "u"}, "/pw", "tpcb")(dests)
        self.assertIn("public.customers", seen["code"])
        self.assertNotIn("tpcb.customers", seen["code"])


class TenantsIntoFanin(unittest.TestCase):
    """The N=3 contract read by fan-in: one source a tenant schema, its destinations prefix.schema.table, and its
    rows' _source label is that prefix (so t002's rows are the tenant t002's)."""

    def test_each_tenant_is_a_source_with_its_own_destinations(self):
        from lfc_fanin import fanin
        vol = "/Volumes/c/ctl/debezium"
        api = Api({f"{vol}/_sources.yaml": b"sources: []\n"})
        r = fake_route(api, catalog_doc())
        r.columns_read = lambda ts, schema=None: {t: COLS["customers"] for t in ts}
        r.targets = lambda: [(f"t00{i}__customer", f"t00{i}", "customer") for i in (1, 2, 3)]
        dests = {f"t00{i}__customer": f"dbz_postgres_pg.t00{i}.customer" for i in (1, 2, 3)}
        classic_snap.log_snapshot(r)(dests)

        class W:   # the fan-in's reader over the same files
            files = types.SimpleNamespace(download=lambda p: types.SimpleNamespace(
                contents=types.SimpleNamespace(read=lambda: api.download(p))),
                list_directory_contents=lambda p: [])
        p = {"parts": {"volume": vol, "source_type": "POSTGRESQL"}, "log": "c.ctl.cdc_log"}
        srcs = fanin.dbz_sources(W, p)
        self.assertEqual([s["label"] for s in srcs], ["dbz_postgres_pg.t001", "dbz_postgres_pg.t002", "dbz_postgres_pg.t003"])
        t2 = next(s for s in srcs if s["label"].endswith(".t002"))
        self.assertEqual(t2["sources"]["customer"].destination, "dbz_postgres_pg.t002.customer")


class ContractSchema(unittest.TestCase):
    """The producer contract's schema.yaml: from the source catalog file, else through the UC connection (the plan's
    introspection, route.Route.schema_doc), so an outside source with only a connection gets its contract."""

    def test_a_file_gives_its_schema_document(self):
        from lfc_source_catalog import source_file
        from zerobus_debezium import route
        doc = catalog_doc()
        r = types.SimpleNamespace(a=types.SimpleNamespace(connection="", database="lfc", service=""), schema="app",
                                  wh=Wh(), catalog_file=lambda: doc, e=types.SimpleNamespace(name="postgres"))
        with unittest.mock.patch("lfc_source_catalog.introspect.introspect") as intro:
            self.assertEqual(route.Route.schema_doc(r), source_file.documents(doc)[0])
        intro.assert_not_called()

    def test_a_connection_introspects_the_schema_the_plan_reads(self):
        from lfc_source_catalog import introspect
        from zerobus_debezium import route
        want = {"tables": [{"name": "customers", "columns": [{"name": "id", "data_type": "integer"}]}]}
        r = types.SimpleNamespace(a=types.SimpleNamespace(connection="conn", database="lfc", service=""), schema="app",
                                  wh=Wh(), catalog_file=lambda: None, e=types.SimpleNamespace(name="postgres"))
        with unittest.mock.patch.object(introspect, "introspect", return_value=(want, {})) as intro:
            self.assertEqual(route.Route.schema_doc(r), want)
        intro.assert_called_once_with(r.wh, "conn", "postgres", "lfc", "app", "", via="remote_query")

    def test_no_file_and_no_connection_is_none(self):
        from zerobus_debezium import route
        r = types.SimpleNamespace(a=types.SimpleNamespace(connection="", database="lfc", service=""), schema="app",
                                  wh=Wh(), catalog_file=lambda: None, e=types.SimpleNamespace(name="postgres"))
        self.assertIsNone(route.Route.schema_doc(r))

    def test_contract_from_the_connection_writes_schema_yaml(self):
        import yaml

        from lfc_source_catalog import source_file
        schema = source_file.documents(catalog_doc())[0]
        api = Api()
        r = fake_route(api, None, schema=schema)
        classic_snap.log_snapshot(r)({"customers": "dbz_postgres_pg.lfc.customers"})
        self.assertEqual(r.claims[0][:2], ("contract", True))
        self.assertEqual(yaml.safe_load(api.files["/Volumes/c/ctl/debezium/_schema/schema.yaml"]), schema)

    def test_no_file_and_no_connection_claims_the_contract_false(self):
        r = fake_route(Api(), None, schema=None)
        got = classic_snap.log_snapshot(r)({"customers": "dbz_postgres_pg.lfc.customers"})
        self.assertIn("--source-catalog or --connection", r.claims[0][2])
        self.assertFalse(r.claims[0][1])
        self.assertEqual(got["rows"], {"customers": 0})

    def test_a_missing_package_is_not_a_claim(self):
        r = fake_route(Api(), None, schema=None)

        def boom():
            raise ModuleNotFoundError("No module named 'sqlglot'")
        r.schema_doc = boom
        with self.assertRaises(ModuleNotFoundError):
            classic_snap.log_snapshot(r)({"customers": "dbz_postgres_pg.lfc.customers"})

