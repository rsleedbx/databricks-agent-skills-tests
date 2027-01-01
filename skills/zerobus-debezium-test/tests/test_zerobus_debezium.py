"""Offline checks of the zerobus_debezium package: each engine's Debezium settings, setup steps and rounds, and the
application.properties text. No database, no workspace.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_zerobus_debezium.py
"""
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
for dep in ("lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-rest", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", dep, "scripts"))

from zerobus_debezium import engines  # noqa: E402

CONN = {"host": "203.0.113.10", "port": 30021, "user": "lfc_user", "password": "p\\w"}


class EngineTest(unittest.TestCase):
    def test_every_engine_has_its_connector_and_offsets(self):
        for name, e in engines.ENGINES.items():
            p = e.source_properties(CONN, "/Volumes/c/s/v/dbz-x", "dbz-x")
            self.assertEqual(p["debezium.source.connector.class"], e.connector, name)
            self.assertEqual(p["debezium.source.offset.storage.file.filename"], "/Volumes/c/s/v/dbz-x/offsets.dat")
            self.assertEqual(p["debezium.source.topic.prefix"], "dbz_x")
            self.assertEqual(p["debezium.source.snapshot.mode"], "no_data")
            self.assertEqual(p["debezium.source.table.include.list"], e.table)

    def test_include_list_covers_each_schema(self):
        e = engines.get("postgres")
        self.assertEqual(e.include_schemas(["s1", "s2"], ["a", "b"]), "s1.a,s1.b,s2.a,s2.b")
        self.assertEqual(e.include_schemas(["s1"], ["a", "b"]), e.include("s1", ["a", "b"]))
        i = engines.get("informix")
        self.assertEqual(i.include_schemas(["s1", "s2"], ["a"], "d1"), "d1.s1.a,d1.s2.a")

    def test_schema_history_where_asked(self):
        """A Volume refuses appends ("Illegal seek"): the notebook puts the history on local disk."""
        p = engines.get("mysql").source_properties(CONN, "/Volumes/c/s/v/x", "x", history_folder="/tmp/run")
        self.assertEqual(p["debezium.source.schema.history.internal.file.filename"], "/tmp/run/schema-history.dat")
        self.assertNotIn("debezium.source.schema.history.internal",
                         engines.get("postgres").source_properties(CONN, "/v", "x"))

    def test_rounds_cover_the_expected_events(self):
        for name, e in engines.ENGINES.items():
            for rnd in (1, 2, 3):
                sql = e.changes(rnd, 100)
                for op, i in e.expected(rnd, 100):
                    self.assertIn(str(i), sql, f"{name} round {rnd}: {op} {i}")
        self.assertIn("COMMIT", engines.get("oracle").changes(1, 100))
        self.assertTrue(engines.get("sqlserver").changes(1, 100).startswith("USE [dbz]"))

    def test_setup_steps_are_known_kinds(self):
        for name, e in engines.ENGINES.items():
            kinds = {st[0] for st in e.setup(CONN)}
            self.assertLessEqual(kinds, {"sql", "shell", "shell_detached", "shell_default", "sleep"}, name)
        self.assertIn("shell_detached", {st[0] for st in engines.get("db2").setup(CONN)})   # the capture agent
        pg = engines.get("postgres").capture(dict(CONN, database="shop"), "s", ["t"])
        self.assertEqual(pg[-1][2], "shop")                       # a publication is per database: run there
        with self.assertRaises(ValueError):
            engines.get("db2").capture(dict(CONN, database="OTHER"), "S", ["T"])

    def test_db2_waits_longer(self):
        self.assertGreater(engines.get("db2").lag_s, engines.get("mysql").lag_s)

    def test_unknown_engine(self):
        with self.assertRaises(ValueError):
            engines.get("sybase")


class SnapshotRouteTest(unittest.TestCase):
    """Which snapshot method each engine's test table gets, and how each method names it."""

    def test_routing_picks_qbc_else_jdbc_else_volume(self):
        from lfc_change_source.qbc import ENGINES as QBC
        from lfc_routing.routing import Policy, snapshot_method
        from lfc_routing.routing import SMALL_MAX_BYTES
        for name in engines.ENGINES:   # a big table: QBC where the query-based connector reads the engine, else jdbc
            got = snapshot_method("t", SMALL_MAX_BYTES + 1, Policy(shared_log="`c`.`s`.`cdc_log`", engine=name))
            self.assertEqual(got, "qbc" if name in QBC else "volume" if name == "yugabytedb"
                             else "jdbc", name)

    def test_rounds_refuse_what_they_dont_take_before_starting(self):
        self.assertEqual(engines.snapshot_method("postgres"), "qbc")
        self.assertEqual(engines.snapshot_method("db2", "/Volumes/c/s/v/pkg.whl"), "jdbc")
        with self.assertRaisesRegex(ValueError, "change-source-package"):
            engines.snapshot_method("db2")
        self.assertEqual(engines.snapshot_method("cockroachdb", "/Volumes/c/s/v/pkg.whl"), "qbc")   # as PostgreSQL
        with self.assertRaisesRegex(ValueError, "volume"):
            engines.snapshot_method("cockroachdb", "/Volumes/c/s/v/pkg.whl", "files")
        self.assertEqual(engines.snapshot_method("db2", "/Volumes/c/s/v/pkg.whl", "jdbc"), "jdbc")   # --snap
        for name in ("postgres", "mysql", "sqlserver", "oracle"):   # jdbc beside their default, qbc
            self.assertEqual(engines.snapshot_method(name, "/Volumes/c/s/v/pkg.whl", "jdbc"), "jdbc")
        with self.assertRaisesRegex(ValueError, "SNAP=jdbc: .*oracle.* only in workspace so far"):
            engines.snapshot_method("informix", "/Volumes/c/s/v/pkg.whl")   # its default, which no URL form serves
        with self.assertRaisesRegex(ValueError, "db2: no query-based connector"):   # the registry's reason
            engines.snapshot_method("db2", "/Volumes/c/s/v/pkg.whl", "qbc")

    def test_jdbc_keeps_its_connection_and_schema_apart_from_qbc(self):
        from zerobus_debezium import snaps
        self.assertEqual(snaps.apart("dbz-mysql-dbz-my", "jdbc", "-"), "dbz-mysql-dbz-my-jdbc")   # TYPE JDBC, not MYSQL
        self.assertEqual(snaps.apart("s_snap_dbz_my", "jdbc"), "s_snap_dbz_my_jdbc")   # not qbc's streaming tables
        self.assertEqual(snaps.apart("s_snap_dbz_my", "qbc"), "s_snap_dbz_my")

    def test_run_passes_observe_to_flowthrough(self):
        from unittest import mock

        from lfc_log_silver import flowthrough
        from zerobus_debezium import bronze_rounds
        wh = types.SimpleNamespace(sql=lambda q: None)
        src = types.SimpleNamespace(watermark=lambda wh: "to")
        with mock.patch.object(flowthrough, "step", lambda *a, **k: k):
            got = bronze_rounds.silver_round(wh, "`c`.`s`", src, "`c`.`snap`.`t`", "`c`.`b`.`cdc_log`", "postgres", "qbc", 1)
        self.assertEqual(got["observe_rounds"], 1)
        self.assertEqual(got["extra"], {"customers": {"snapshot_table": "`c`.`snap`.`t`", "position": None}})

    def test_observe_leaves_a_round_to_pin_the_plan(self):
        from zerobus_debezium import snaps
        self.assertEqual((snaps.observe_refused(1, 2), snaps.observe_refused(0, 0)), ("", ""))
        self.assertIn("0 to 1", snaps.observe_refused(2, 2))   # every round observed: the plan never checked
        self.assertTrue(snaps.observe_refused(-1, 2))

    def test_run_in_ws_checks_its_connection_takes_the_method(self):
        from zerobus_debezium import run_in_ws
        jdbc_c, pg_c = {"name": "j", "connection_type": "JDBC"}, {"name": "p", "connection_type": "POSTGRESQL"}
        self.assertEqual(run_in_ws.connection_refused(jdbc_c, "jdbc", "postgres"), "")
        self.assertEqual(run_in_ws.connection_refused(pg_c, "qbc", "postgres"), "")
        self.assertIn("POSTGRESQL type, and --snap jdbc reads through a JDBC one", run_in_ws.connection_refused(pg_c, "jdbc", "postgres"))
        self.assertIn("a POSTGRESQL one", run_in_ws.connection_refused(jdbc_c, "qbc", "postgres"))

    def test_names_per_method(self):
        from lfc_change_source import SNAPSHOTS
        from lfc_source_contract import jdbc
        ora = engines.get("oracle").source(CONN)
        self.assertEqual(SNAPSHOTS["qbc"].source_names("oracle", ora["database"], ora["schema"], ora["table"]),
                         {"catalog": "FREEPDB1", "schema": "LFC_USER", "table": "CUSTOMERS"})
        my = engines.get("mysql").source(CONN)
        self.assertIsNone(SNAPSHOTS["qbc"].source_names("mysql", my["database"], my["schema"], my["table"])["catalog"])
        db2 = engines.get("db2").source(CONN)
        t = jdbc.table_name("db2", db2["schema"], db2["table"])
        self.assertEqual(t, "DBZ.CUSTOMERS")
        self.assertEqual(SNAPSHOTS["jdbc"].snapshot_table("c", "s", t), "`c`.`s`.`customers`")
        self.assertEqual(jdbc.url("db2", "h", 30024, "LFCDB", tls=False), "jdbc:db2://h:30024/LFCDB")
        self.assertEqual(jdbc.table_name("oracle", ora["schema"], ora["table"]), "LFC_USER.CUSTOMERS")
        self.assertEqual(jdbc.url("oracle", "h", 1521, ora["database"]),   # the PDB's service, encryption required
                         "jdbc:oracle:thin:@//h:1521/FREEPDB1?oracle.net.encryption_client=REQUIRED")
        self.assertEqual(jdbc.url("oracle", "h", 2484, "FREEPDB1", tls="tcps"), "jdbc:oracle:thin:@tcps://h:2484/FREEPDB1")
        with self.assertRaisesRegex(ValueError, "informix: postgres"):
            jdbc.url("informix", "h", 9088, "lfcddemo")
        with self.assertRaises(ValueError):
            SNAPSHOTS["qbc"].source_names("db2", "LFCDB", "DBZ", "customers")


class PropertiesTest(unittest.TestCase):
    def test_render_escapes_backslashes(self):
        self.assertEqual(engines.render({"a": "p\\w", "b": 1}), "a=p\\\\w\nb=1\n")

    def test_sink_table_unquoted(self):
        s = engines.sink_properties("https://1.zerobus.r.azuredatabricks.net", "https://adb-1.azuredatabricks.net",
                                    "app", "sec", "`c`.`s`.`cdc_log`")
        self.assertEqual(s["debezium.sink.zerobus.table"], "c.s.cdc_log")
        self.assertEqual(s["debezium.sink.type"], "zerobus")


class RunEngineTest(unittest.TestCase):
    """What the VM run needs of each engine: T read and parsed as the shell did, and the shell's properties."""

    def test_positions_parse_as_the_shell_did(self):
        cases = {
            "postgres": ("0/1A2B3C8 27439048", 27439048, "LSN 0/1A2B3C8"),
            "yugabytedb": (str(1764400000123456 << 12), 1764400000123456000, "us)"),
            "sqlserver": ("0000002a:00000150:0001", 0x2a * 281474976710656 + 0x150 * 65536 + 1, "log LSN"),
            "oracle": ("3141592\n", 3141592, "SCN 3141592"),
            "db2": ("0000000000000000000000000001F4A0", 0x1F4A0, "ASN synch point"),
            "cockroachdb": ("1764400000123456789.0000000001", 1764400000123456789, "cluster time"),
            "informix": ("", 0, "Debezium's start"),
            "mysql": ("binlog.000002\t1234\t\t\tuuid:1-9", 2 * 17592186044416 + 1234 * 4096 - 1, "binlog.000002:1234"),
        }
        for name, (value, ns, label) in cases.items():
            got = engines.get(name).position_of(value)
            self.assertEqual(got[0], ns, name)
            self.assertIn(label, got[1], name)
        self.assertTrue(engines.get("db2").position_moves)
        self.assertTrue(engines.get("sqlserver").position_sql({"database": "tpch1"}).startswith("USE [tpch1];"))
        self.assertIn("SHOW BINARY LOG STATUS", engines.get("mysql").position_sql({}))   # MySQL 8.4's name
        self.assertIn("dbz_slot_2", engines.get("yugabytedb").position_sql({"slot": "dbz_slot_2"}))

    def test_postgres_slot_made_with_the_publication(self):
        conn = {**CONN, "slot": "dbz_slot_1", "publication": "dbz_pub", "make_slot": True}
        sql = engines.get("postgres").capture(conn, "tpch1", ["orders"])[0][1]
        self.assertLess(sql.index("CREATE PUBLICATION dbz_pub"),
                        sql.index("pg_create_logical_replication_slot('dbz_slot_1'"))
        self.assertNotIn("pg_create_logical", engines.get("postgres").capture(CONN, "tpch1", ["orders"])[0][1])

    def test_the_shells_properties(self):
        pg = engines.get("postgres").source_properties(
            {**CONN, "database": "tpch1", "slot": "dbz_slot_1", "publication": "dbz_pub", "sslmode": "require"},
            "/debezium/data", "pg1-zerobus", heartbeat_ms=None, topic_prefix="pg1", tables="tpch1.orders")
        want = {"connector.class": "io.debezium.connector.postgresql.PostgresConnector", "topic.prefix": "pg1",
                "database.dbname": "tpch1", "database.sslmode": "require", "slot.name": "dbz_slot_1",
                "publication.name": "dbz_pub", "publication.autocreate.mode": "disabled",
                "table.include.list": "tpch1.orders", "snapshot.mode": "no_data",
                "offset.storage.file.filename": "/debezium/data/offsets.dat"}
        for k, v in want.items():
            self.assertEqual(pg[f"debezium.source.{k}"], v, k)
        self.assertNotIn("debezium.source.heartbeat.interval.ms", pg)
        crdb = engines.get("cockroachdb").source_properties(
            {**CONN, "password": "", "database": "shop1", "cursor": "1764400000123456789.0000000001",
             "server_name": "crdb1"}, "/debezium/data", "crdb1-zerobus-s0", topic_prefix="crdb1")
        for k, v in {"connector.class": "io.debezium.connector.cockroachdb.CockroachDBConnector",
                     "database.sslmode": "disable", "database.server.name": "crdb1", "database.password": "",
                     "cockroachdb.changefeed.cursor": "1764400000123456789.0000000001",
                     "cockroachdb.changefeed.sink.type": "sinkless",
                     "cockroachdb.changefeed.include.updated": "true"}.items():
            self.assertEqual(crdb[f"debezium.source.{k}"], v, k)
        self.assertNotIn("debezium.source.schema.history.internal", crdb)
        yb = engines.get("yugabytedb").source_properties({**CONN, "connector": "x.YbConnector"}, "/d", "yb1-zerobus")
        self.assertEqual(yb["debezium.source.connector.class"], "x.YbConnector")   # YB_CONNECTOR_CLASS
        self.assertEqual(engines.get("yugabytedb").seq, "ts_ns")
        sink = engines.sink_properties("https://zb", "https://ws", "app", "s", "c.s.cdc_log", max_record_bytes=10000000)
        self.assertEqual(sink["debezium.sink.zerobus.max.record.bytes"], "10000000")
        self.assertNotIn("debezium.sink.zerobus.max.record.bytes", engines.sink_properties("z", "w", "a", "s", "t"))


if __name__ == "__main__":
    unittest.main()
