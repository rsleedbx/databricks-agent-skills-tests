"""zerobus_debezium.source offline, on a recorded VM: each engine's container, databases, fill, audit triggers, capture
and T, in the shell's order, with no password on a command line.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_source.py
"""
import base64
import io
import os
import re
import tarfile
import tempfile
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import names, settings, source  # noqa: E402

MODEL = os.path.join(HERE, "..", "models", "shop.yaml")
E = 1764400000


class VM:
    """A recorded VM: every (command, input), and an answer by what the command or its input asks."""

    def __init__(self, answers=()):
        self.calls, self.answers = [], list(answers)

    def __call__(self, cmd, input=None):
        self.calls.append((cmd, input))
        text = f"{cmd}\n{input or ''}"
        for pat, out in self.answers:
            if re.search(pat, text):
                return out() if callable(out) else out
        if "FROM msdb.dbo.cdc_jobs" in text:   # SQL Server's capture job, read back: the defaults, running
            return "maxtrans\tmaxscans\tcontinuous\tpollinginterval\trunning\n500\t10\t1\t5\t1\n"
        if "ONLINE' AND name IN" in text:   # SQL Server's catalog, hop 1: every database asked for is there
            return "name\n" + "".join(n + "\n" for n in re.findall(r"N'([^']+)'", text.split("AND name IN", 1)[1]))
        if ".sys.schemas s JOIN" in text or ".sys.columns c" in text:   # hops 2 and 3: customers and orders a schema
            parts = re.findall(r"SELECT N'([^']+)' AS table_catalog.*?s\.name IN \(([^)]*)\)", text, re.S)
            rows = [(d, x) for d, ss in parts for x in re.findall(r"N'([^']+)'", ss)]
            if ".sys.columns c" not in text:
                return "table_catalog\ttable_schema\ttables\n" + "".join(f"{d}\t{x}\t2\n" for d, x in rows)
            return ("table_catalog\ttable_schema\ttable_name\n"
                    + "".join(f"{d}\t{x}\t{t}\n" for d, x in rows for t in ("customers", "orders")))
        if "datallowconn AND datname IN" in text:   # PostgreSQL's, YugabyteDB's, CockroachDB's hop 1
            return "datname\n" + "".join(n + "\n" for n in re.findall(r"'([^']+)'", text.split("datname IN", 1)[1]))
        if "current_database()" in text and "for d in " in cmd:   # PostgreSQL's hops 2 and 3: each database's own schema
            dbs = cmd.split("for d in ", 1)[1].split("; do", 1)[0].split()
            asked = re.findall(r"'([^']+)'", text.split("nspname IN", 1)[1].split(")", 1)[0])
            hit = [d for d in dbs if d in asked]
            if "count(*) AS tables" in text:
                return "".join(f"table_catalog\ttable_schema\ttables\n{d}\t{d}\t2\n" for d in hit)
            return "".join(f"table_catalog\ttable_schema\ttable_name\n{d}\t{d}\tcustomers\n{d}\t{d}\torders\n" for d in hit)
        if re.search(r"SELECT '[^']+' AS table_catalog", text):   # CockroachDB's hops 2 and 3
            parts = re.findall(r"SELECT '([^']+)' AS table_catalog.*?table_schema IN \(([^)]*)\)", text, re.S)
            rows = [(d, x) for d, ss in parts for x in re.findall(r"'([^']+)'", ss)]
            if "count(*) AS tables" in text:
                return "table_catalog\ttable_schema\ttables\n" + "".join(f"{d}\t{x}\t2\n" for d, x in rows)
            return ("table_catalog\ttable_schema\ttable_name\n"
                    + "".join(f"{d}\t{x}\t{t}\n" for d, x in rows for t in ("customers", "orders")))
        if "information_schema.tables" in text or "user_tables" in text or "syscat.tables" in text \
                or "systables" in text:
            return "table_name\ncustomers\norders\n"
        return ""

    def index(self, pat):
        return next(k for k, (c, i) in enumerate(self.calls) if re.search(pat, f"{c}\n{i or ''}"))

    def has(self, pat):
        return any(re.search(pat, f"{c}\n{i or ''}") for c, i in self.calls)


def run(engine, *args, answers=()):
    s = settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", engine, *args])
    vm = VM(answers)
    src = source.start(vm, s, names.of("rlee", engine, "shop", E), "CREATE TABLE customers (id INT);\n", MODEL,
                       log=lambda m: None, sleep=lambda s: None)
    return src, vm


class Start(unittest.TestCase):
    def test_postgres_in_the_shells_order(self):
        src, vm = run("postgres", answers=[(r"confirmed_flush_lsn", "lsn\n0/16B3D80 23805312\n"),
                                           (r"SELECT version", "version\nPostgreSQL 16.4\n")])
        start = vm.calls[0][0]
        self.assertIn(f"network create rlee-pg-dbz-{E}", start)
        self.assertIn(f"--network-alias postgres --env-file /tmp/dbz-rlee-pg-{E}/src.env -p 30026:5432 ", start)
        self.assertIn("-c max_replication_slots=5", start)                       # nsrc + 4
        order = [vm.index(p) for p in (r"pg_isready", r"CREATE DATABASE shop1", r"CREATE TABLE customers",
                                       r"python /dg/fill.py pg shop1", r"CREATE TABLE shop1.audit",
                                       r"CREATE PUBLICATION dbz_pub",
                                       r"pg_create_logical_replication_slot\('dbz_slot_1'",
                                       r"confirmed_flush_lsn")]
        self.assertEqual(order, sorted(order))
        self.assertIn("SET search_path TO shop1;", vm.calls[vm.index(r"CREATE TABLE customers")][1])   # srcq
        db = src.dbs[0]
        self.assertEqual((db.t_ns, db.t_hlc), (23805312, "slot dbz_slot_1 at LSN 0/16B3D80"))
        self.assertEqual((src.tables, src.version), (["customers", "orders"], "PostgreSQL 16.4"))

    def test_no_password_on_a_command_line(self):
        _, vm = run("oracle", answers=[(r"^cat .*/src.pw", "Psecret1\n"), (r"current_scn", "CURRENT_SCN\n4242\n")])
        for cmd, _ in vm.calls:
            self.assertNotIn("Psecret1", cmd)
        self.assertTrue(vm.has(r'IDENTIFIED BY "Psecret1"'))                     # on stdin
        self.assertIn("cat > /tmp/dbz-rlee-oracle-", vm.calls[0][0])            # sq.sh on stdin, mounted at /lfc
        self.assertIn("oracle-sq.sh", vm.calls[0][1] or "")

    def test_oracle_restarts_once_then_captures_each_schema(self):
        src, vm = run("oracle", "--nsrc", "2", answers=[(r"^cat .*/src.pw", "Pw\n"),
                                                        (r"user_tables", "TABLE_NAME\nCUSTOMERS\nORDERS\n"),
                                                        (r"current_scn", "CURRENT_SCN\n4242\n")])
        self.assertEqual(sum("STARTUP MOUNT" in (i or "") for _, i in vm.calls), 1)
        self.assertTrue(vm.has(r"ALTER TABLE SHOP2\.CUSTOMERS ADD SUPPLEMENTAL LOG DATA"))
        self.assertEqual([d.t_hlc for d in src.dbs], ["SCN 4242", "SCN 4242"])

    def test_cockroachdb_one_cluster_time_for_every_database(self):
        hlc = "cluster_logical_timestamp\n1764400000123456789.0000000001\n"
        src, vm = run("cockroachdb", "--nsrc", "2", answers=[(r"cluster_logical_timestamp", hlc)])
        self.assertLess(vm.index(r"kv.rangefeed.enabled"), vm.index(r"CREATE DATABASE shop1"))
        self.assertFalse(vm.has(r"CREATE TABLE \S*audit"))                      # AS OF SYSTEM TIME is its truth
        self.assertEqual({(d.t_ns, d.t_hlc) for d in src.dbs},
                         {(1764400000123456789, "1764400000123456789.0000000001")})
        self.assertIn("-p 30026:26257 ", vm.calls[0][0])                       # schema through a UC connection

    def test_yugabytedb_hybrid_time(self):
        src, _ = run("yugabytedb", answers=[(r"yb_restart_commit_ht", "yb_restart_commit_ht\n7228437262942855168\n")])
        self.assertEqual(src.dbs[0].t_us, 7228437262942855168 >> 12)
        self.assertEqual(src.dbs[0].t_ns, (7228437262942855168 >> 12) * 1000)

    def test_db2_reads_t_once_it_moved(self):
        points = iter(["SP\n0000000000000000000000000001A0B0\n", "SP\n0000000000000000000000000001A0B0\n",
                       "SP\n0000000000000000000000000001A0C8\n"])
        src, vm = run("db2", "--nsrc", "2", answers=[(r"IBMSNAP_REGISTER", lambda: next(points))])
        self.assertTrue(vm.has(r"DB2_4K_DEVICE_SUPPORT=ON"))
        self.assertLess(vm.index(r"PCKCACHESZ 16384"), vm.index(r"fill.py db2 SHOP1"))   # the fill's settings first
        self.assertLess(vm.index(r"sqllib/bin/asncap"), vm.index(r"ASNCDC.ADDTABLE\('SHOP1'"))
        self.assertFalse(vm.has(r"GRANT DBADM ON DATABASE TO USER DB2INST1"))   # the owner: SQL0554N
        self.assertEqual({d.t_ns for d in src.dbs}, {0x1A0C8})

    def test_db2_takes_a_synch_point_that_holds(self):   # the reinit moved it before the first read
        src, _ = run("db2", answers=[(r"IBMSNAP_REGISTER", "SP\n0000000000001689000000000004B984\n")])
        self.assertEqual(src.dbs[0].t_ns, 0x4B984)

    def test_informix_starts_its_client_first_and_t_is_debeziums_start(self):
        src, vm = run("informix")
        self.assertLess(vm.index(rf"run -d --name rlee-sq-{E}"), vm.index(r"SELECT 1 AS ok FROM sysmaster"))
        self.assertTrue(vm.has(r"CREATE DATABASE shop1 WITH LOG"))
        self.assertTrue(vm.has(r"--sessions 1"))
        self.assertEqual((src.dbs[0].t_ns, src.dbs[0].t_hlc), (0, "Debezium's start, after the snapshot"))

    def test_mysql_no_t_yet_and_empty_skips_the_fill(self):
        src, vm = run("mysql", "--empty")
        self.assertIn("--gtid-mode=ON", vm.calls[0][0])
        self.assertFalse(vm.has(r"fill\.py"))
        copy = vm.calls[vm.index(r"base64 -d \| tar -xf -")][1]                  # the scripts are there for the export
        names_in = tarfile.open(fileobj=io.BytesIO(base64.b64decode(copy))).getnames()
        self.assertTrue({"fill.py", "sq.py", "export.py", "dbapi.py"} <= set(names_in))   # dbapi: fill's connect
        self.assertIsNone(src.dbs[0].t_ns)

    def test_sqlserver_capture_and_lsn_in_the_sources_database(self):
        src, vm = run("sqlserver", answers=[(r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])
        self.assertTrue(vm.has(r"localhost/lfc-datagen-mssql"))
        self.assertTrue(vm.has(r"sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders'"))
        self.assertEqual(src.dbs[0].t_ns, 0x2a * 281474976710656 + 0x110 * 65536 + 3)
        self.assertFalse(vm.has(r"sp_cdc_change_job"))                           # no --capture-job: only read back
        self.assertEqual(src.capture_job, {
            "shop1": "maxtrans 500, maxscans 10, continuous 1, pollinginterval 5, running"})

    def test_capture_job_set_restarted_and_read_back(self):
        back = "maxtrans\tmaxscans\tcontinuous\tpollinginterval\trunning\n5000\t100\t1\t0\t1\n"
        src, vm = run("sqlserver", "--capture-job", "5000,100,0",
                      answers=[(r"sp_cdc_change_job", back), (r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])
        sql = vm.calls[vm.index(r"sp_cdc_change_job")][1]
        self.assertIn("@maxtrans = 5000, @maxscans = 100, @pollinginterval = 0", sql)
        self.assertLess(sql.index("sp_cdc_stop_job"), sql.index("sp_cdc_start_job"))   # started once it's stopped
        self.assertLess(sql.index("sp_cdc_start_job"), sql.index("FROM msdb.dbo.cdc_jobs WHERE"))
        self.assertEqual(src.capture_job["shop1"],
                         "maxtrans 5000, maxscans 100, continuous 1, pollinginterval 0, running, set and restarted")

    def test_capture_job_already_on_the_setting_is_not_restarted(self):   # a clone of a master saved on it
        src, vm = run("sqlserver", "--capture-job", "500,10,5",
                      answers=[(r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])
        self.assertFalse(vm.has(r"sp_cdc_change_job"))
        self.assertEqual(src.capture_job["shop1"],
                         "maxtrans 500, maxscans 10, continuous 1, pollinginterval 5, running")

    def test_capture_job_that_reads_back_otherwise_fails(self):
        with self.assertRaisesRegex(source.Failed, "reads back 500,10,5"):
            run("sqlserver", "--capture-job", "5000,100,0",
                answers=[(r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])

    def test_capture_job_unreadable_is_recorded_without_a_setting(self):
        def no_msdb():
            raise RuntimeError("The SELECT permission was denied on the object 'sysjobactivity'")
        src, _ = run("sqlserver", answers=[(r"FROM msdb.dbo.cdc_jobs", no_msdb),
                                           (r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])
        self.assertTrue(src.capture_job["shop1"].startswith("not read: The SELECT permission was denied"))

    def test_capture_job_setting_checked(self):
        s = settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", "sqlserver", "--phase", "0"])
        self.assertIn("PHASE=0", settings.check(s))                               # the source only: for a master
        for bad in (["--engine", "postgres", "--capture-job", "500,10,5"], ["--capture-job", "500,10"]):
            s = settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", "sqlserver", *bad])
            self.assertIn("CAPTURE_JOB", settings.check(s))

    def test_a_failed_step_names_it(self):
        def boom(cmd, input=None):
            if "CREATE TABLE customers" in (input or ""):
                raise RuntimeError("ERROR: syntax")
            return VM()(cmd, input)
        s = settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", "postgres"])
        with self.assertRaisesRegex(source.Failed, "postgres setup of shop1 failed"):
            source.start(boom, s, names.of("rlee", "postgres", "shop", E), "CREATE TABLE customers (id INT);\n",
                         MODEL, log=lambda m: None, sleep=lambda s: None)


class Review(unittest.TestCase):
    def test_client_status_not_trs(self):
        _, vm = run("postgres", answers=[(r"confirmed_flush_lsn", "lsn\n0/1 1\n")])
        self.assertTrue(vm.calls[vm.index(r"CREATE TABLE customers")][0].startswith("set -o pipefail; "))

    def test_oracle_fails_without_the_all_columns_log_group(self):
        _, vm = run("oracle", answers=[(r"^cat .*/src.pw", "Pw\n"), (r"user_tables", "TABLE_NAME\nCUSTOMERS\n"),
                                       (r"current_scn", "CURRENT_SCN\n1\n")])
        self.assertTrue(vm.has(r"table_name = 'CUSTOMERS' AND log_group_type = 'ALL COLUMN LOGGING'"))

    def test_slot_oracle_setup_checks_log_groups_after_its_table(self):
        from zerobus_debezium import engines
        st = [t for _, t, *r in engines.get("oracle").setup({"password": "p", "user": "u"})]
        table = next(k for k, t in enumerate(st) if "CREATE TABLE LFC_USER" in t)
        self.assertTrue(all("ALL COLUMN LOGGING" not in t for t in st[:table]))
        self.assertIn("ALL COLUMN LOGGING", st[-1])

    def test_main_takes_model_and_prefix_whole(self):
        seen = {}
        def fake_start(go, s, n, ddl_run, model_yaml, **kw):
            seen.update(model=s.model, prefix=s.prefix, source=n.source)
            raise source.Failed("stop here")
        old = source.start, source.model_ddl
        source.start, source.model_ddl = fake_start, lambda *a, **k: ("", {}, "", "")
        try:
            with tempfile.TemporaryDirectory() as w:
                rc = source.main(["--catalog", "c", "--engine", "postgres", "--vm-ip", "x", "--model", "tpch",
                                  "--prefix", "rlee", "--epoch", "1", "--model-yaml", MODEL, "--work", w])
        finally:
            source.start, source.model_ddl = old
        self.assertEqual((rc, seen), (2, {"model": "tpch", "prefix": "rlee", "source": "rlee-pg-1"}))


class AvailabilityGroup(unittest.TestCase):
    """--ag: SQL Server's source is an availability group: changes on the primary, Debezium and the UC connection on
    the readable secondary."""

    SYNC = (r"synchronization_state_desc", "synchronization_state_desc\nSYNCHRONIZED\n")
    LSN = (r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")

    def test_the_secondary_is_published_and_each_database_joins_after_its_capture(self):
        src, vm = run("sqlserver", "--ag", "--nsrc", "2",
                      answers=[self.SYNC, (r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])
        start = vm.calls[0][0]
        primary, secondary = start.split(f"--name rlee-mssql-{E}-r ")
        self.assertNotIn("-p 30026:1433", primary)                               # the primary isn't published
        self.assertIn("--hostname mssqls ", secondary)
        self.assertIn("-p 30026:1433 ", secondary)
        self.assertIn("MSSQL_ENABLE_HADR=1", primary)
        self.assertTrue(vm.has(r"CREATE AVAILABILITY GROUP \[ag1764400000\] WITH \(CLUSTER_TYPE = NONE\) FOR REPLICA"))
        self.assertTrue(vm.has(rf"exec -i rlee-mssql-{E}-r sh /lfc/sq.sh master\n[\s\S]*JOIN WITH"))
        for d in ("shop1", "shop2"):   # CDC, then the join, then T
            order = [vm.index(p) for p in (rf"USE \[{d}\];[\s\S]*sp_cdc_enable_table",
                                           rf"ADD DATABASE \[{d}\]", rf"USE \[{d}\];\nSELECT log_end_lsn")]
            self.assertEqual(order, sorted(order))
        self.assertLess(vm.index(r"CREATE AVAILABILITY GROUP"), vm.index(r"ADD DATABASE \[shop1\]"))
        self.assertEqual(src.dbs[1].t_ns, 0x2a * 281474976710656 + 0x110 * 65536 + 3)

    def test_the_password_stays_in_the_containers(self):   # the certificate's: sqlcmd's $(MSSQL_SA_PASSWORD)
        _, vm = run("sqlserver", "--ag", answers=[self.SYNC, self.LSN])
        self.assertTrue(vm.has(r"ENCRYPTION BY PASSWORD = '\$\(MSSQL_SA_PASSWORD\)'"))

    def test_a_secondary_that_never_synchronizes_stops_the_run(self):
        with self.assertRaisesRegex(source.Failed, "not SYNCHRONIZED"):
            run("sqlserver", "--ag", answers=[(r"synchronization_state_desc", "x\nSYNCHRONIZING\n")])

    def test_debezium_reads_the_secondary_read_committed(self):
        from zerobus_debezium import engines
        e = engines.get("sqlserver")
        p = e.source_properties({"host": "mssqls", "port": 1433, "user": "sa", "password": "x", "database": "d",
                                 "replica": True}, "/f", "n")
        self.assertEqual(p["debezium.source.snapshot.isolation.mode"], "read_committed")
        self.assertNotIn("debezium.source.database.applicationIntent", p)   # it would switch Debezium to snapshot
        self.assertNotIn("debezium.source.snapshot.isolation.mode",
                         e.source_properties({"host": "h", "port": 1, "user": "u", "password": "x"}, "/f", "n"))

    def test_only_sqlserver_through_the_connection(self):
        for args in (["--engine", "mysql", "--ag"], ["--engine", "sqlserver", "--ag", "--schema-via", "volume"]):
            self.assertTrue(settings.check(settings.parse(["--vm-ip", "x", *args])).startswith("AG:"))
        self.assertEqual(names.patterns("rlee")["container"].fullmatch(f"rlee-mssql-{E}-r") is not None, True)


class OneDatabase(unittest.TestCase):
    """--one-database: SQL Server's sources are schemas of one database (the model's name), so one Debezium Server and
    one capture job serve them all."""

    def test_a_schema_a_source_in_one_database_one_t(self):
        lsns = iter(["lsn\n0000002a:00000110:0003\n", "lsn\n0000002a:00000200:0001\n"])
        src, vm = run("sqlserver", "--one-database", "--ag", "--nsrc", "2",
                      answers=[AvailabilityGroup.SYNC, (r"dm_db_log_stats", lambda: next(lsns))])
        self.assertEqual([(d.database, d.schema) for d in src.dbs], [("shop", "shop1"), ("shop", "shop2")])
        self.assertTrue(vm.has(r"CREATE SCHEMA \[shop2\]"))
        self.assertTrue(vm.has(r"CREATE USER \[lfc_shop2\] WITHOUT LOGIN WITH DEFAULT_SCHEMA = \[shop2\]"))
        ddl = vm.calls[vm.index(r"CREATE TABLE customers")]
        self.assertIn("sq.sh shop", ddl[0])                                   # in the one database
        self.assertTrue(ddl[1].startswith("EXECUTE AS USER = N'lfc_shop1';"))  # unqualified names: its schema
        self.assertTrue(vm.has(r"fill\.py sqlserver shop2 .*--database shop "))
        self.assertTrue(vm.has(r"CREATE TABLE shop2\.audit"))
        self.assertTrue(vm.has(r"@source_schema = N'shop2', @source_name = N'orders'"))
        self.assertEqual(sum("ADD DATABASE [shop]" in (i or "") for _, i in vm.calls), 2)   # the second: already in
        self.assertEqual({d.t_ns for d in src.dbs}, {0x2a * 281474976710656 + 0x200 * 65536 + 1})   # one T, the last

    def test_only_sqlserver_one_server(self):
        why = settings.check(settings.parse(["--vm-ip", "x", "--engine", "mysql", "--one-database"]))
        self.assertTrue(why.startswith("ONE_DATABASE"))
        self.assertTrue(settings.check(settings.parse(["--vm-ip", "x", "--engine", "sqlserver", "--one-database",
                                                       "--dbz-shards", "2"])))   # refused (by DBZ_SHARDS first)


class FillsAtOnce(unittest.TestCase):
    """Every source's tables, then the fills at once (FILL_AT_ONCE), then each one's audit, capture and T."""

    def test_every_fill_before_any_capture_and_the_image_checked_each_fill(self):
        _, vm = run("sqlserver", "--nsrc", "3", answers=[(r"dm_db_log_stats", "lsn\n0000002a:00000110:0003\n")])
        fills = [vm.index(rf"fill\.py sqlserver dbo .*--database shop{i} ") for i in (1, 2, 3)]
        self.assertEqual([vm.has(rf"fill\.py sqlserver dbo .*--database shop{i} .*--seed {i - 1}\b") for i in (1, 2, 3)],
                         [True] * 3)   # each source's rows its own, the first's as before
        self.assertLess(vm.index(r"sq.sh shop3\n[\s\S]*CREATE TABLE customers"), min(fills))   # tables first
        self.assertLess(max(fills), vm.index(r"sp_cdc_enable_table"))                      # then every fill
        self.assertEqual(sum(1 for c, _ in vm.calls if "image exists" in c), 4)   # once before, then each fill's check

    def test_informix_fills_one_at_a_time(self):
        self.assertNotIn("informix", source.FILL_TOGETHER)


class ModelDdl(unittest.TestCase):
    def test_empty_drops_the_datagen_tags(self):
        try:
            shaped, expected, ddl, run_ = source.model_ddl(MODEL, 0.001, "postgres", empty=True)
        except ImportError as x:
            self.skipTest(f"statschema's dependencies: {x}")
        self.assertIn("COMMENT ON", ddl)
        self.assertNotIn("COMMENT ON", run_)
        self.assertEqual([t["name"] for t in expected["tables"]], ["customers", "orders"])


if __name__ == "__main__":
    unittest.main()


class CaptureLock(unittest.TestCase):
    """Two capture setups on one database at the same time take turns (the database's own lock), so neither races
    past the other's exists check."""

    def test_sqlserver_enables_under_the_databases_application_lock(self):
        from zerobus_debezium import engines
        text = engines.get("sqlserver").capture({"database": "tpch"}, "dbo", ["orders", "lineitem"], False)[0][1]
        lock, first, release = (text.index(x) for x in ("sp_getapplock", "sp_cdc_enable_db", "sp_releaseapplock"))
        self.assertLess(lock, first)
        self.assertLess(text.rindex("sp_cdc_enable_table"), release)
        self.assertIn("@LockOwner = N'Session'", text)   # across the GO batches of one connection
        self.assertIn("IF @r < 0 THROW", text)            # not granted: the setup fails, it doesn't go on unlocked

    def test_postgres_creates_and_adds_under_an_advisory_lock(self):
        from zerobus_debezium import engines
        text = engines.get("postgres").capture({"database": "d", "publication": "p"}, "public", ["t"], False)[0][1]
        self.assertTrue(text.startswith("DO $$BEGIN PERFORM pg_advisory_xact_lock(hashtext('lfc_capture:p'));"))
        self.assertLess(text.index("pg_advisory_xact_lock"), text.index("CREATE PUBLICATION"))


class CockroachCapture(unittest.TestCase):
    def test_the_login_gets_select_and_changefeed_on_the_tables(self):   # a TPC master's model is a schema of its own
        from zerobus_debezium import engines
        steps = engines.get("cockroachdb").capture({"database": "lfc", "user": "lfc_user"}, "tpcc", ["orders", "item"],
                                                   False)
        self.assertEqual([s[1] for s in steps], [
            "SET CLUSTER SETTING kv.rangefeed.enabled = true;\n",
            'GRANT SELECT, CHANGEFEED ON TABLE "lfc"."tpcc"."orders", "lfc"."tpcc"."item" TO "lfc_user";\n'])
        self.assertEqual(len(engines.get("cockroachdb").capture({"user": "root"}, "public", ["t"], False)), 1)


class SourceMaster(unittest.TestCase):
    """--source-master: the source set up once, kept on JuiceFS, cloned for each later run."""

    ARGS = ("--one-database", "--ag", "--nsrc", "2", "--source-master", "m1")
    SYNC, LSN = AvailabilityGroup.SYNC, AvailabilityGroup.LSN

    def meta(self, **over):
        import json

        from zerobus_debezium import source_master
        s = settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", "--engine", "sqlserver", *self.ARGS])
        with open(MODEL) as f:
            key = source_master.key(s, "CREATE TABLE customers (id INT);\n", f.read())
        return json.dumps({"key": {**key, **over}, "ag_name": "ag1700000000", "tables": ["customers", "orders"]})

    def test_a_build_sets_up_on_jufs_then_saves_and_takes_t_after_the_restart(self):
        src, vm = run("sqlserver", *self.ARGS, answers=[(r"master\.json; then", "none\n"), self.SYNC, self.LSN])
        self.assertFalse(src.cloned)
        self.assertIn(f"-v /mnt/jfs/runs/rlee-mssql-{E}/primary:/var/opt/mssql:", vm.calls[vm.index(r"podman.* run -d --name rlee-mssql-")][0])
        self.assertIn(f"-v /mnt/jfs/runs/rlee-mssql-{E}/secondary:/var/opt/mssql:", vm.calls[vm.index(r"--name rlee-mssql-\d+-r ")][0])
        order = [vm.index(p) for p in (r"chown 10001:0", r"sp_cdc_enable_table", r"SHUTDOWN;",
                                       r"juicefs clone --preserve /mnt/jfs/runs/\S+/primary /mnt/jfs/masters/vm/m1/primary",
                                       r"start rlee-mssql-", r"SELECT log_end_lsn")]
        self.assertEqual(order, sorted(order))                                   # T after the nodes start again
        order = [vm.index(p) for p in (r"EXEC \[shop\].sys.sp_cdc_stop_job @job_type = N'capture'(?s:.*)WHILE @k < 900",
                                       rf"SHUTDOWN;.*exec -i rlee-mssql-{E} sh", rf"SHUTDOWN;.*exec -i rlee-mssql-{E}-r sh")]
        self.assertEqual(order, sorted(order))   # the capture job, then the primary, then its secondary
        self.assertTrue(vm.has(r"WHILE @k < 900 AND EXISTS(?s:.*)IF EXISTS(?s:.*)THROW 50000, N'a capture job still runs after the stop and its wait \(STOP_WAIT 900 s\) in one of: shop;"))

        self.assertEqual(src.meta["ag_name"], f"ag{E}")
        self.assertFalse(vm.has(r"master\.json >/dev/null"))                     # master.json: after the read-backs
        self.assertTrue(vm.has(r"rm -rf -- /mnt/jfs/masters/vm/m1 && sudo -n install -d -m 700 /mnt/jfs/masters/vm/m1 && "
                               r"sudo -n juicefs clone"))                        # the folder closed before the passwords
        self.assertTrue(vm.has(rf"timeout 300 podman.* wait rlee-mssql-{E} rlee-mssql-{E}-r"))   # stopped, not killed
        self.assertFalse(vm.has(r"stop -t 60"))

    def test_a_build_saves_the_capture_job_setting_into_the_master(self):   # its clones start on it, no restart
        _, vm = run("sqlserver", *self.ARGS, "--capture-job", "5000,100,0",
                    answers=[(r"master\.json; then", "none\n"), (r"sp_cdc_change_job", "5000\t100\t1\t0\t1\n"),
                             self.SYNC, self.LSN])
        self.assertLess(vm.index(r"sp_cdc_change_job"), vm.index(r"SHUTDOWN;"))

    def test_a_clone_skips_the_setup_and_keeps_the_masters_group(self):
        src, vm = run("sqlserver", *self.ARGS, answers=[(r"master\.json; then", self.meta()), self.SYNC, self.LSN])
        self.assertTrue(src.cloned)
        self.assertTrue(vm.has(r"juicefs clone --preserve /mnt/jfs/masters/vm/m1/secondary /mnt/jfs/runs/\S+/secondary"))
        self.assertTrue(vm.has(r"cat /mnt/jfs/masters/vm/m1/src\.env > "))
        for skipped in (r"CREATE TABLE customers", r"fill\.py", r"sp_cdc_enable_table", r"CREATE AVAILABILITY GROUP",
                        r"ADD DATABASE", r"head -c 18 /dev/urandom", r"MSSQL_ENABLE_HADR"):
            self.assertFalse(vm.has(skipped), skipped)
        self.assertTrue(vm.has(r"SELECT TOP 1 1 FROM \[shop1\]\.\[customers\]"))   # its own table answers
        self.assertLess(vm.index(r"synchronization_state_desc"), vm.index(r"SELECT log_end_lsn"))
        self.assertEqual(src.tables, ["customers", "orders"])

    def test_a_master_made_for_another_source_is_refused(self):
        with self.assertRaisesRegex(source.Failed, r"made for another source \(nsrc: 3 -> 2\)"):
            run("sqlserver", *self.ARGS, answers=[(r"master\.json; then", self.meta(nsrc=3))])

    def test_an_unfinished_master_is_built_again(self):
        src, vm = run("sqlserver", *self.ARGS, answers=[(r"master\.json; then", "unfinished\n"), self.SYNC, self.LSN])
        self.assertFalse(src.cloned)
        self.assertTrue(vm.has(r"rm -rf -- /mnt/jfs/masters/vm/m1 && "))

    def test_sqlserver_on_a_cloud_vm_only(self):
        from zerobus_debezium import source_master
        base = ["--catalog", "c", "--vm-ip", "x", "--source-master"]
        self.assertIn("sqlserver only", source_master.refused(settings.parse([*base, "m", "--engine", "postgres"])))
        self.assertIn("letters, digits", source_master.refused(settings.parse([*base, "a/b", "--engine", "sqlserver"])))
        for bad in ("..", ".m", "m1\n"):
            self.assertIn("letters, digits", source_master.refused(settings.parse([*base, bad, "--engine", "sqlserver"])))
        self.assertEqual(source_master.refused(settings.parse([*base, "m", "--engine", "sqlserver"])), "")


class MasterFiles(unittest.TestCase):
    def test_the_read_backs_go_into_the_master_and_come_back(self):
        import types

        from zerobus_debezium import source_master
        from zerobus_debezium import source_changes
        stored, seen = {}, []
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            for name, text in (("counts-1.tsv", "customers\t5\n"), ("snapT-2-orders.tsv", "id\n1\n"),
                               ("state-1.tsv", "x\n"), ("run.json", "{}")):
                with open(os.path.join(a, name), "w") as f:
                    f.write(text)

            def go(cmd, input=None):
                seen.append(cmd)
                if "tar -xzf" in cmd:
                    # GNU tar (the VM's) reads a gzipped tar from a pipe only with -z
                    stored["tar"] = input
                return stored.get("tar", "") if "tar -C" in cmd else ""

            def mk(w):
                v = types.SimpleNamespace(w=w, go=go, s=settings.parse(["--vm-ip", "x", "--source-master", "m1"]),
                                          observe=lambda *x: None)
                v.file = lambda n: os.path.join(w, n)
                v.write = lambda n, t: open(v.file(n), "w").write(t)
                return v
            src = source.Source("sqlserver", master=source_master.paths("m1", "c1"), meta={"key": {}})
            source_changes.master_save(mk(a), src)
            self.assertTrue(seen[-1].endswith("mv /mnt/jfs/masters/vm/m1/master.json.tmp "
                                              "/mnt/jfs/masters/vm/m1/master.json"))   # last, moved into place
            source_changes.master_files(mk(b), src)
            self.assertEqual(sorted(os.listdir(b)), ["counts-1.tsv", "snapT-2-orders.tsv", "state-1.tsv"])
            with open(os.path.join(b, "snapT-2-orders.tsv")) as f:
                self.assertEqual(f.read(), "id\n1\n")


class Catalog(unittest.TestCase):
    """SQL Server's catalog: three hops for every source at once (databases, schemas, columns), each limited to the
    one before's and batched by databases, never a query a schema."""

    def test_three_hops_for_every_source_not_a_query_a_schema(self):
        _, vm = run("sqlserver", "--nsrc", "3", answers=[AvailabilityGroup.LSN])
        hops = [k for k, (c, i) in enumerate(vm.calls)
                if re.search(r"ONLINE' AND name IN|\.sys\.schemas s JOIN|\.sys\.columns c", f"{c}\n{i or ''}")]
        self.assertEqual(len(hops), 3)                                            # 3 hops, not 3 sources
        self.assertFalse(vm.has(r"information_schema\.tables"))
        self.assertTrue(all(vm.has(rf"N'shop{i}' AS table_catalog") for i in (1, 2, 3)))   # each database, one statement
        self.assertTrue(vm.has(r"cat > /tmp/dbz-rlee-mssql-\d+/catalog\.tsv"))   # the columns kept on the host
        self.assertLess(hops[-1], vm.index(r"sp_cdc_enable_table"))              # before the first capture

    def test_a_database_not_on_the_server_stops_at_the_first_hop(self):
        with self.assertRaisesRegex(source.Failed, "databases not on the server.*shop2"):
            run("sqlserver", "--nsrc", "2", answers=[(r"ONLINE' AND name IN", "name\nshop1\n"), AvailabilityGroup.LSN])

    def test_the_hops_batch_databases(self):
        from zerobus_debezium import remote_schema
        scope = {f"db{i}": ["dbo"] for i in range(250)}
        self.assertEqual([len(b) for b in remote_schema.batches(scope)], [100, 100, 50])
        sql = remote_schema.mssql_catalog(remote_schema.batches(scope)[2])
        self.assertEqual(sql.count("UNION ALL"), 49)
        self.assertIn("FROM [db249].sys.tables t", sql)
        self.assertEqual(remote_schema.catalog_tables("table_catalog\ttable_schema\ttable_name\nd\ts\tb\nd\ts\ta\nd\ts\ta\n"),
                         {("d", "s"): ["a", "b"]})

    def test_postgres_a_shell_loop_a_hop_not_a_query_a_source(self):
        """PostgreSQL: a query reaches only its own database, so hops 2 and 3 run the client in each database, all
        in one VM command (a shell loop), the same statement in each: two commands for three sources, not six."""
        _, vm = run("postgres", "--nsrc", "3", answers=[(r"confirmed_flush_lsn", "lsn\n0/1 1\n")])
        loops = [c for c, i in vm.calls if "for d in " in c and "current_database()" in (i or "")]
        self.assertEqual(len(loops), 2)
        self.assertTrue(all("for d in shop1 shop2 shop3; do" in c for c in loops))
        self.assertFalse(vm.has(r"information_schema\.tables"))                    # pg_catalog, not information_schema
        self.assertTrue(vm.has(r"nspname IN \('shop1', 'shop2', 'shop3'\)"))

    def test_cockroachdb_three_statements_for_every_database(self):
        _, vm = run("cockroachdb", "--nsrc", "3",
                    answers=[(r"cluster_logical_timestamp", "cluster_logical_timestamp\n1700000000000000000.0000000000\n")])
        hops = [k for k, (c, i) in enumerate(vm.calls)
                if re.search(r"datallowconn AND datname IN|SELECT '[^']+' AS table_catalog", f"{c}\n{i or ''}")]
        self.assertEqual(len(hops), 3)
        self.assertTrue(vm.has(r"FROM shop3\.information_schema\.columns c"))      # each database by name, one statement
