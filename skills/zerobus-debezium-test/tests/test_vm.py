"""zerobus_debezium.vm offline: what it refuses, the checks' schema.tsv, and the producer's secret step.

    python -m pytest skills/zerobus-debezium-test/tests/test_vm.py
"""
import contextlib
import os
import sys
import tempfile
import unittest

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import harness_run, settings, vm  # noqa: E402
from lfc_change_source import pipeline  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.cdc_log import position_of  # noqa: E402
from lfc_log_silver import dashboard  # noqa: E402
from lfc_log_silver import history as silver_history  # noqa: E402
from lfc_log_silver.silver import SUFFIX as HIST_SUFFIX  # noqa: E402
from lfc_rest import uc  # noqa: E402
from zerobus_debezium import change_sources, producers, round_steps, routing_policy, run_claims, run_cleanup, run_sources, schema_document, silver_build, snapshot_export, snapshot_tables, source_changes  # noqa: E402
from zerobus_debezium import control  # noqa: E402
from zerobus_debezium import destination  # noqa: E402
from zerobus_debezium import engines  # noqa: E402
from zerobus_debezium import run_in_vm  # noqa: E402
from zerobus_debezium import synth_source  # noqa: E402
from zerobus_debezium.model_sql import SQLD  # noqa: E402
from zerobus_debezium.remote_schema import DTYPE  # noqa: E402
from zerobus_debezium.remote_schema import FETCH  # noqa: E402
from zerobus_debezium.remote_schema import FETCH_MYSQL  # noqa: E402
from zerobus_debezium.remote_schema import HIDDEN  # noqa: E402
from zerobus_debezium.remote_schema import ORACLE_FETCH  # noqa: E402
from zerobus_debezium.remote_schema import PG_TYPES  # noqa: E402
from lfc_change_source.producer import DebeziumServer, Spec  # noqa: E402


def set_sources(v):
    """main's v.sources (sources_of reads it): the synthetic sources when the run's settings say synth."""
    from zerobus_debezium import run_sources
    v.sources = run_sources.SYNTH_SOURCES if getattr(getattr(v, "s", None), "synth", False) else run_sources.VM_SOURCES
    return v



def parse(*args):
    return settings.parse(["--catalog", "c", "--vm-ip", "203.0.113.10", *args])


def run_of(engine: str):
    """The real source.Run of an engine (its export_command, fill's connection), its container calls recorded nowhere."""
    from zerobus_debezium import names, source
    return source.Run(lambda cmd, input=None: "", parse("--engine", engine),
                      names.of("rlee", engine, "shop", 1764400000), log=lambda *a: None)


class Refuse(unittest.TestCase):
    def test_crdb_merge_runs(self):
        self.assertEqual(vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge")), "")

    def test_postgres_with_remote_query_runs(self):
        self.assertEqual(vm.refuse(parse("--engine", "postgres", "--silver", "merge", "--snap", "remote_query")), "")
        self.assertEqual(vm.refuse(parse("--engine", "postgres", "--silver", "merge")), "")   # --snap files: COPY
        self.assertIn("no export to object storage", vm.refuse(parse(
            "--engine", "postgres", "--silver", "merge", "--snap", "object_store", "--snap-store-file", "/f",
            "--snap-location", "abfss://c@a.dfs.core.windows.net/d")))

    def test_sqlserver_with_remote_query_runs(self):
        rq = parse("--engine", "sqlserver", "--silver", "merge", "--snap", "remote_query")
        self.assertEqual((vm.refuse(rq), rq.rounds, rq.schema_via), ("", "3", "connection"))
        self.assertIn("--schema-via connection", vm.refuse(parse("--engine", "sqlserver", "--silver", "merge",
                                                                 "--schema-via", "volume")))
        self.assertEqual(vm.refuse(parse("--engine", "sqlserver")), "")   # its defaults run as they are
        files = parse("--engine", "sqlserver", "--silver", "merge", "--schema-via", "connection")   # export.py's
        self.assertEqual((vm.refuse(files), files.snap, files.before), ("", "files", False))

    def test_oracle_with_remote_query_and_three_rounds_runs(self):
        o = parse("--engine", "oracle", "--silver", "merge", "--snap", "remote_query")
        self.assertEqual(vm.refuse(o), "")
        self.assertEqual((o.rounds, o.schema_via, o.before), ("3", "connection", True))   # the connection's schema
        self.assertNotIn("before", o.drop_fields.split(","))
        self.assertNotIn("source", o.drop_fields.split(","))   # its events are ordered by source.scn
        self.assertIn("ROUNDS=3", vm.refuse(parse("--engine", "oracle", "--silver", "merge", "--snap", "remote_query",
                                                  "--rounds", "5")))
        self.assertEqual(vm.refuse(parse("--engine", "oracle", "--silver", "merge", "--schema-via", "connection")), "")
        self.assertEqual(parse("--engine", "oracle").schema_via, "connection")   # the UC connection's schema

    def test_yugabytedb_with_remote_query_and_zerobus_runs(self):
        yb = ("--engine", "yugabytedb", "--silver", "merge", "--snap", "remote_query")
        self.assertEqual(vm.refuse(parse(*yb, "--sink", "zerobus")), "")
        self.assertIn("--sink zerobus", vm.refuse(parse(*yb)))   # the shell's default for it: Kafka Connect
        self.assertIn("--sink zerobus", settings.check(parse("--engine", "yugabytedb", "--before")))   # the shell's too
        self.assertEqual(settings.check(parse("--engine", "yugabytedb")), "")   # its Kafka route as it was
        self.assertEqual(vm.refuse(parse(*yb[:4], "--sink", "zerobus")), "")   # --snap files: COPY under yb_read_time
        self.assertTrue(parse(*yb).before)

    def test_other_engines_and_modes_not_supported_yet(self):
        self.assertIn("--sink zerobus (kafka: CockroachDB, YugabyteDB) only; the rest is not supported yet", vm.refuse(parse(
            "--engine", "postgres", "--silver", "merge", "--snap", "remote_query", "--sink", "kafka")))
        self.assertEqual(vm.refuse(parse("--engine", "cockroachdb")), "")   # SILVER=pipeline, the default
        self.assertEqual(vm.refuse(parse("--engine", "postgres", "--snap", "remote_query")), "")   # pipeline, every engine
        self.assertEqual(vm.refuse(parse("--engine", "db2", "--snap", "files")), "")
        self.assertIn("ROUNDS=0", vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge", "--pipes", "2")))

    def test_shards_of_producers_and_of_silver_run(self):
        crdb = ("--engine", "cockroachdb", "--silver", "merge")
        self.assertEqual(vm.refuse(parse(*crdb, "--dbz-shards", "3")), "")
        self.assertEqual(vm.refuse(parse(*crdb, "--pipes", "2", "--split")), "")
        self.assertIn("DBZ_SHARDS", vm.refuse(parse("--engine", "postgres", "--silver", "merge", "--snap",
                                                    "remote_query", "--dbz-shards", "2")))

    def test_mysql_with_remote_query_runs_its_schema_through_the_connection(self):
        rq = parse("--engine", "mysql", "--silver", "merge", "--snap", "remote_query")
        self.assertEqual(vm.refuse(rq), "")
        self.assertEqual((rq.schema_via, rq.before, rq.rounds), ("connection", True, "5"))
        self.assertNotIn("source", rq.drop_fields.split(","))   # its events are ordered by source's binlog position
        self.assertEqual(vm.refuse(parse("--engine", "mysql", "--silver", "merge", "--schema-via", "connection")), "")
        self.assertIn("no export to object storage", vm.refuse(parse(
            "--engine", "mysql", "--silver", "merge", "--snap", "object_store", "--snap-store-file", "/f",
            "--snap-location", "abfss://c@a.dfs.core.windows.net/d")))
        self.assertEqual(parse("--engine", "mysql").schema_via, "connection")
        for e in settings.ENGINES:   # every engine runs on its defaults alone
            self.assertEqual(vm.refuse(parse("--engine", e)), "", e)


class HostModes(unittest.TestCase):
    """--schema-via volume (CockroachDB's schema read on the host), --lima, an existing principal, PostgreSQL's COPY."""

    def test_crdb_schema_on_the_host_and_lima(self):
        self.assertEqual(vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge", "--schema-via", "volume")), "")
        self.assertIn("--schema-via connection", vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge",
                                                                 "--schema-via", "volume", "--snap", "remote_query")))
        lima = settings.parse(["--catalog", "c", "--lima", "l", "--engine", "cockroachdb", "--silver", "merge"])
        self.assertEqual((vm.refuse(lima), lima.schema_via), ("", "volume"))
        rq = settings.parse(["--catalog", "c", "--lima", "l", "--engine", "cockroachdb", "--silver", "merge",
                             "--snap", "remote_query", "--schema-via", "connection"])
        self.assertIn("--lima with --schema-via volume and --snap files only", vm.refuse(rq))
        self.assertIn("--schema-via connection", vm.refuse(parse("--engine", "mysql", "--silver", "merge",
                                                                 "--snap", "remote_query", "--schema-via", "volume")))

    def test_an_existing_principal(self):
        with tempfile.NamedTemporaryFile("w") as f:
            s = parse("--engine", "cockroachdb", "--silver", "merge", "--sp-client-id", "app-1", "--sp-secret-file",
                      f.name)
            self.assertEqual(vm.refuse(s), "")
        self.assertIn("SP_SECRET_FILE", vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge",
                                                        "--sp-client-id", "app-1")))

    def test_existing_principal_secret_goes_to_the_host_and_stays(self):
        from types import SimpleNamespace
        from unittest import mock
        with tempfile.TemporaryDirectory() as w:
            sf = os.path.join(w, "sp.secret")
            with open(sf, "w") as f:
                f.write("s3cr3t\n")
            sent = []
            v = SimpleNamespace(s=parse("--engine", "cockroachdb", "--silver", "merge", "--sp-client-id", "app-1",
                                        "--sp-secret-file", sf), n=SimpleNamespace(schema="sch", principal="p"),
                                api=SimpleNamespace(host="https://h"), wh=None, rd="/tmp/rd", sp_id=None,
                                go=lambda c, i=None: sent.append((c, i)), link=lambda *a: None, log=lambda m: None)
            set_sources(v)
            with mock.patch.object(uc, "create_schema"), mock.patch.object(destination, "new_principal") as new, \
                    mock.patch.object(destination, "change_log") as log:
                self.assertEqual(producers.make_destination(v), "app-1")
            new.assert_not_called()
            self.assertEqual(log.call_args[0][3], "app-1")
            self.assertEqual(sent, [("umask 077; mkdir -p /tmp/rd && cat > /tmp/rd/zb.secret", "s3cr3t")])
            self.assertIsNone(v.sp_id)   # cleanup leaves it

    def test_types_and_defaults_as_the_connections_query(self):
        from zerobus_debezium import host_reads
        self.assertEqual(host_reads.db_type("numeric", "12", "2"), "DECIMAL(12,2)")
        self.assertEqual(host_reads.db_type("bigint", "", ""), "BIGINT")
        self.assertEqual(host_reads.db_type("jsonb", "", ""), "STRING")
        self.assertEqual(host_reads.literal("0:::DECIMAL"), "0")
        self.assertEqual(host_reads.literal("0:::INT8"), "")   # FETCH's rule: a cast's name of letters only
        self.assertEqual(host_reads.literal("'x':::STRING"), "'x'")
        self.assertEqual(host_reads.literal("now():::TIMESTAMP"), "")
        for k, t in PG_TYPES.items():   # FETCH's CASE is made from the same map
            self.assertIn(f"WHEN '{k}' THEN '{t}'", FETCH)

    def test_schema_rows_read_on_the_host(self):
        """SCHEMA_VIA=volume: each source's rows from the catalog.tsv the setup wrote on the host (every source's, in
        three hops), read once a run, not a query a source."""
        from types import SimpleNamespace
        from zerobus_debezium import host_reads
        seen = []
        out = ("table_catalog\ttable_schema\ttable_name\tordinal_position\tcolumn_name\tdata_type\tnumeric_precision\t"
               "numeric_scale\tin_pk\tcolumn_default\tdatetime_precision\n"
               "shop1\tpublic\torders\t2\tamount\tnumeric\t12\t2\t0\t0:::DECIMAL\tNULL\n"
               "shop1\tpublic\torders\t1\tid\tbigint\tNULL\tNULL\t1\tunique_rowid()\tNULL\n"
               "shop2\tpublic\torders\t1\tid\tbigint\tNULL\tNULL\t1\t\tNULL\n")
        v = SimpleNamespace(s=parse("--engine", "cockroachdb"), rd="/tmp/dbz-x", catalog_rows=None,
                            go=lambda q: seen.append(q) or out)
        set_sources(v)
        rows = host_reads.schema_rows(v, SimpleNamespace(database="shop1", schema="public"))
        self.assertEqual(rows, [("orders", 1, "id", "BIGINT", 1, ""), ("orders", 2, "amount", "DECIMAL(12,2)", 0, "0")])
        self.assertEqual(host_reads.schema_rows(v, SimpleNamespace(database="shop2", schema="public")),
                         [("orders", 1, "id", "BIGINT", 1, "")])
        self.assertEqual(seen, ["cat /tmp/dbz-x/catalog.tsv 2>/dev/null || true"])   # once for both sources
        with self.assertRaises(RuntimeError):
            host_reads.schema_rows(SimpleNamespace(s=parse("--engine", "postgres"), rd="/tmp/y", catalog_rows=None,
                                                   go=lambda q: ""), SimpleNamespace(database="a", schema="a"))

    def test_postgres_qbc_runs_after_round_one_and_its_pipelines_go(self):
        q = parse("--engine", "postgres", "--silver", "merge", "--snap", "qbc")
        self.assertEqual(vm.refuse(q), "")
        self.assertIn("through the connection", vm.refuse(parse("--engine", "postgres", "--silver", "merge", "--snap",
                                                                 "qbc", "--schema-via", "volume")))
        from types import SimpleNamespace
        from unittest import mock
        from zerobus_debezium import names
        v = SimpleNamespace(s=q, n=names.of("rlee", "postgres", "shop", 1764400000), api=object(), P="podman",
                            go=lambda c: "")
        set_sources(v)
        with mock.patch.object(pipeline, "find", side_effect=lambda api, name: [f"id-{name}"]), \
                mock.patch.object(destination, "find_principal", return_value=None):
            run_cleanup.leftovers(v)   # --cleanup <epoch>: its pipelines found by name, then deleted
        self.assertEqual(v.qbc, ["id-rlee-pg-dbz-1764400000-snap1"])

    def test_a_qbc_pipeline_that_fails_its_run_is_still_deleted(self):
        from types import SimpleNamespace
        from unittest import mock
        from zerobus_debezium import names, workspace
        claims = []
        v = SimpleNamespace(s=parse("--engine", "postgres", "--silver", "merge", "--snap", "qbc"), api=object(),
                            n=names.of("rlee", "postgres", "shop", 1764400000), conn="c", qbc=[], log=lambda m: None,
                            dbs=[SimpleNamespace(i=1, database="shop1", schema="shop1")], file=lambda n: n,
                            claim=lambda *a: claims.append(a), tables=["orders"], plan_now=None, me="me", wh=None)
        set_sources(v)
        from lfc_change_source import qbc
        with mock.patch.object(workspace, "snapshot", side_effect=RuntimeError("run failed")), \
                mock.patch.object(qbc, "keys_from_tsv", return_value={}), \
                mock.patch.object(pipeline, "find", return_value=["p1"]):
            with self.assertRaises(harness_run.Stop):
                snapshot_tables.plan_snapshots(v)
        self.assertEqual((v.qbc, claims[0][:2]), (["p1"], ("snapshot-contract", False)))

    def test_postgres_copy_lands_in_silvers_layout(self):
        import base64
        import io
        import tarfile
        from types import SimpleNamespace
        from zerobus_debezium import host_reads
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tf:
            for name, data in (("./1/orders.csv", b"id\n1\n"), ("./1/", None)):
                ti = tarfile.TarInfo(name)
                if data is None:
                    ti.type = tarfile.DIRTYPE
                    tf.addfile(ti)
                else:
                    ti.size = len(data)
                    tf.addfile(ti, io.BytesIO(data))
        sql, cmds = [], []
        with tempfile.TemporaryDirectory() as w:
            db = SimpleNamespace(i=1, database="shop1", schema="shop1")
            v = SimpleNamespace(dbs=[db], tables=["orders"], P="podman", n=SimpleNamespace(source="src"),
                                s=parse("--engine", "postgres"),
                                destp={1: "postgres1.shop1"}, use=lambda i: None, file=lambda n: os.path.join(w, n),
                                r=SimpleNamespace(sql=lambda t, d, sc: sql.append(t)),
                                go=lambda c: cmds.append(c) or base64.b64encode(buf.getvalue()).decode())
            set_sources(v)
            host_reads.pg_export(v)
            self.assertEqual(open(os.path.join(w, "snap", "orders", "postgres1.shop1", "orders.csv")).read(), "id\n1\n")
        self.assertIn('COPY (SELECT * FROM shop1."orders") TO STDOUT WITH (FORMAT csv, HEADER, NULL \'\\N\', FORCE_QUOTE *);', sql[0])


class Kafka(unittest.TestCase):
    """SINK=kafka: Kafka Connect with Debezium Server's connector settings, each record cdc_log's row (Envelope)."""

    def test_crdb_and_yugabytes_own_connector_run(self):
        self.assertEqual(vm.refuse(parse("--engine", "cockroachdb", "--silver", "merge", "--sink", "kafka")), "")
        yb = parse("--engine", "yugabytedb", "--silver", "merge")   # the shell's default for it: kafka, --snap files
        self.assertEqual((vm.refuse(yb), yb.sink, yb.snap, yb.before), ("", "kafka", "files", False))
        self.assertIn("--sink zerobus", vm.refuse(parse("--engine", "yugabytedb", "--silver", "merge", "--snap",
                                                        "remote_query")))   # its connector: no before images
        e, seqx, replay = harness_run.ordering("yugabytedb", "kafka")
        self.assertEqual((e.connector, e.seq, seqx, replay),
                         ("io.debezium.connector.postgresql.YugabyteDBConnector", "lsn", "value:source:lsn::BIGINT", 0))
        self.assertEqual(harness_run.ordering("yugabytedb")[0].seq, "ts_ns")   # Debezium Server's PostgreSQL connector

    def test_yugabytes_snapshot_is_at_lsn_zero(self):
        from types import SimpleNamespace
        v = SimpleNamespace(s=parse("--engine", "yugabytedb", "--silver", "merge"), e=harness_run.ordering("yugabytedb", "kafka")[0],
                            dbs=[SimpleNamespace(t_ns=1796134486905281623)])
        set_sources(v)
        self.assertEqual(snapshot_tables.t_position(v, 1), "0")   # T is a hybrid time; the log is in LSN order
        v.e = harness_run.ordering("cockroachdb")[0]
        self.assertEqual(snapshot_tables.t_position(v, 1), "1796134486905281623")

    def test_connector_file_from_debezium_servers_settings(self):
        from zerobus_debezium import kafka_connect
        props = {"debezium.source.connector.class": "X", "debezium.source.name": "crdb1-zerobus",
                 "debezium.source.offset.storage": "o", "debezium.source.offset.storage.file.filename": "/data/o",
                 "debezium.source.table.include.list": "public.a", "debezium.transforms": "slim",
                 "debezium.transforms.slim.type": "R", "debezium.transforms.slim.exclude": "before"}
        p = kafka_connect.connector_properties(props, ".*", "c.s.cdc_log")
        self.assertEqual(p["connector.class"], "X")
        self.assertNotIn("offset.storage", p)   # the worker's
        self.assertEqual((p["transforms"], p["transforms.slim.exclude"]), ("slim,envelope", "before"))
        self.assertEqual((p["transforms.envelope.type"], p["transforms.envelope.target.replacement"]),
                         ("lfc.connect.Envelope", "c.s.cdc_log"))

    def test_worker_logs_in_with_a_placeholder_only(self):
        from zerobus_debezium import kafka_connect
        w = kafka_connect.worker_properties("https://123.zerobus.eastus.azuredatabricks.net", "app-1", "https://h",
                                            ["c.s.cdc_log"], "yugabytedb")
        self.assertEqual(w["producer.bootstrap.servers"], "123.zerobus.eastus.azuredatabricks.net:9092")
        self.assertIn('clientSecret="@ZB_SECRET@" workspaceUrl="https://h" workspaceId="123" tables="c.s.cdc_log"',
                      w["admin.sasl.jaas.config"])
        self.assertEqual(w["plugin.path"], "/plugins/yugabytedb,/plugins/lfc")

    def test_files_secrets_container_and_wait(self):
        from zerobus_debezium import kafka_connect
        ran, status = [], iter(['{"connector": {"state": "RUNNING"}, "tasks": [{"state": "UNASSIGNED"}]}',
                                '{"connector": {"state": "RUNNING"}, "tasks": [{"state": "RUNNING"}]}'])

        def run(cmd, input=None):
            ran.append((cmd, input))
            return next(status) if "/status" in cmd else "running" if " inspect " in cmd else ""
        k = kafka_connect.KafkaConnect(run, "/tmp/rd/connect", "w", "net", "podman", "cockroachdb",
                                       {1: {"name": "crdb1-zerobus", "x": "1"}}, {"a": "b"},
                                       {"@ZB_SECRET@": "/tmp/rd/zb.secret"}, "/nowhere", "img", sleep=lambda s: None)
        self.assertEqual(k.files(), ["/cfg/worker.properties", "/cfg/connector1.properties"])
        self.assertEqual([c for c, i in ran if i], ["umask 077; cat > /tmp/rd/connect/cfg/worker.properties",
                                                    "umask 077; cat > /tmp/rd/connect/cfg/connector1.properties"])
        self.assertTrue(all("sed -i" in c for c, _ in ran if "zb.secret" in c))   # put in on the host
        k.wait()
        self.assertEqual(sum("/status" in c for c, _ in ran), 2)
        failed = kafka_connect.KafkaConnect(lambda c, i=None: '{"connector": {"state": "RUNNING"}, "tasks": [{"state": '
                                            '"FAILED", "trace": "boom"}]}', "/h", "w", "n", "p", "cockroachdb",
                                            {1: {"name": "c1"}}, {}, {}, "/x", "img", sleep=lambda s: None)
        with self.assertRaises(RuntimeError):
            failed.wait()
        gone = kafka_connect.KafkaConnect(lambda c, i=None: "exited" if " inspect " in c else "NONE refused", "/h", "w",
                                          "n", "p", "cockroachdb", {1: {"name": "c1"}}, {}, {}, "/x", "img",
                                          sleep=lambda s: None)
        with self.assertRaisesRegex(RuntimeError, "isn't running"):   # an exited worker: said at once, its log
            gone.wait()

    def test_rounds_0_asks_the_worker_whether_each_connector_streams(self):
        from types import SimpleNamespace
        from zerobus_debezium import modes
        claims = []
        k = SimpleNamespace(connectors={1: {"name": "crdb1-zerobus"}}, status=lambda c: "RUNNING RUNNING")
        v = SimpleNamespace(kafka=k, producers=["w"], tables=["a", "b"], P="podman", go=lambda c: "",
                            claim=lambda *a: claims.append(a), observe=lambda *a: None)
        modes.producers(v)
        self.assertEqual(claims, [("producer-streaming-crdb1-zerobus", True,
                                   "Kafka Connect: connector crdb1-zerobus and its task RUNNING over 2 table(s)")])
        k.status, claims[:] = (lambda c: "RUNNING FAILED boom"), []
        modes.producers(v)
        self.assertFalse(claims[0][1])

    def test_envelope_names_cdc_logs_columns(self):   # the transform's row is the table's, column for column
        with open(os.path.join(HERE, "..", "scripts", "kafka-connect", "Envelope.java")) as f:
            java = f.read()
        from lfc_change_source.producer import zerobus_log_sql
        ddl = zerobus_log_sql("`c`.`s`.`cdc_log`", "app")[0]   # the table both producers write
        for col in ("target_table", "destination", "partition", "operation", "idempotency_key", "key", "value",
                    "source_position", "headers"):
            self.assertIn(f'.field("{col}"', java)
            self.assertIn(col, ddl)


class ExportPy(unittest.TestCase):
    """--snap files on MySQL, SQL Server and Oracle: export.py once the producers stream, fill's login, binary as hex."""

    def test_after_the_producers_before_round_1(self):
        from types import SimpleNamespace
        for e in ("mysql", "sqlserver", "oracle"):
            s = parse("--engine", e, "--silver", "merge", "--schema-via", "connection")
            self.assertTrue(harness_run.exports_later(SimpleNamespace(s=s)), e)
            snapshot_export.export_snapshot(SimpleNamespace(s=s, src=lambda q: self.fail("not before the producers")))
        self.assertFalse(harness_run.exports_later(SimpleNamespace(s=parse("--engine", "mysql", "--snap", "remote_query"))))

    def test_fills_connection_and_image(self):
        from types import SimpleNamespace
        from zerobus_debezium import source
        db = SimpleNamespace(i=1, database="d1", schema="S1")
        my = run_of("mysql").export_command(db, ["a", "b"], "/h/snap/1")
        self.assertIn(f"{source.PY} sh -c 'pip install -q --disable-pip-version-check pymysql && python /dg/export.py "
                      "mysql d1 --host mysql --port 3306 --user root --database d1 --password-file /pw --tables a,b "
                      "--out /out'", my)
        self.assertTrue(my.startswith("rm -rf /h/snap/1 && mkdir -p /h/snap/1 && "))
        ms = run_of("sqlserver").export_command(db, ["a"], "/o")
        self.assertIn(f"{source.MSSQL_PY} sh -c", ms)   # mssql-python's ODBC needs fill's image
        self.assertIn("export.py sqlserver S1 --host mssql --port 1433 --user sa --database d1 --password-file /pw "
                      "--trust-server-certificate --tables a", ms)
        self.assertIn("export.py oracle S1 --host oracle --user d1 --database FREEPDB1 --password-file /pw",
                      run_of("oracle").export_command(db, ["A"], "/o"))

    def test_a_planned_remote_query_names_no_database_in_its_source(self):   # review: table mode can't parse it
        import contextlib
        from types import SimpleNamespace
        from unittest import mock
        got = []
        v = SimpleNamespace(s=parse("--engine", "sqlserver", "--silver", "merge", "--snap", "remote_query"),
                            n=SimpleNamespace(snapshot_schema=lambda i: f"x_snap{i}", epoch=1), vol="/Volumes/c/s/v",
                            dbs=[SimpleNamespace(i=1, database="d1", schema="s1")], destp={1: "p1.s1"}, conn="conn",
                            wh=SimpleNamespace(sql=lambda q: None, id="w"), snap_schemas=[], plan_now={},
                            file=lambda n: f"/tmp/{n}", claim=lambda *a: None,
                            py=lambda *a, check=True: got.extend(a) or SimpleNamespace(returncode=1, stderr="stop"))
        set_sources(v)
        with mock.patch.object(snapshot_tables, "plan_snapshots"), contextlib.suppress(harness_run.Stop):
            snapshot_tables.snapshot_contract(v, True)
        self.assertEqual(got[got.index("--mode") + 1], "table")
        self.assertEqual(got[got.index("--source") + 1].count("="), 2)   # prefix=target=schema.yaml

    def test_intake_reads_binary_as_hex(self):   # export.py writes binary as hex; PostgreSQL's COPY as \\x...
        for e, binhex in (("mysql", True), ("db2", True), ("postgres", False)):
            self.assertEqual("--binhex" in intake_args(e), binhex, e)


def intake_args(engine: str) -> list:
    """snapshot_contract's snapshot-intake.py arguments for an engine's --snap files."""
    import contextlib
    from types import SimpleNamespace
    got = []
    s = parse("--engine", engine, "--silver", "merge", *(("--schema-via", "connection") if engine == "mysql" else ()))
    v = SimpleNamespace(s=s, n=SimpleNamespace(snapshot_schema=lambda i: f"x_snap{i}", epoch=1), vol="/Volumes/c/s/v",
                        dbs=[SimpleNamespace(i=1, database="d1", schema="s1")], destp={1: "p1.s1"}, conn="conn",
                        wh=SimpleNamespace(sql=lambda q: None, id="w"), snap_schemas=[], file=lambda n: f"/tmp/{n}",
                        py=lambda *a, check=True: got.extend(a) or SimpleNamespace(returncode=1, stderr="stop"),
                        claim=lambda *a: None)
    set_sources(v)
    with contextlib.suppress(harness_run.Stop):
        snapshot_tables.snapshot_contract(v, False)
    return got


class Db2(unittest.TestCase):
    def test_a_char_is_typed_string(self):   # TPC-B's fillers: a bare CHAR is refused (DATATYPE_MISSING_SIZE)
        self.assertEqual(harness_run.db_type({"name": "b_filler", "type": "char", "length": 88}), "STRING")

    def test_merge_runs_with_files_the_models_schema_and_three_rounds(self):
        s = parse("--engine", "db2", "--silver", "merge")
        self.assertEqual((vm.refuse(s), s.snap, s.schema_via, s.rounds, s.before), ("", "files", "volume", "3", False))
        for snap in ("remote_query", "object_store"):
            self.assertTrue(vm.refuse(parse("--engine", "db2", "--silver", "merge", "--snap", snap)), snap)
        self.assertIn("BEFORE", vm.refuse(parse("--engine", "db2", "--silver", "merge", "--before")))
        self.assertIn("ROUNDS=3", vm.refuse(parse("--engine", "db2", "--silver", "merge", "--rounds", "5")))
        self.assertEqual(settings.check(parse("--engine", "db2")), "")   # the shell's pipeline route as before

    def test_schema_is_the_model_in_upper_case_with_its_foreign_keys(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as w:
            with open(os.path.join(w, "shaped.yaml"), "w") as f:
                f.write("tables:\n- name: orders\n  columns:\n  - {name: id, type: long, primary_key: true}\n"
                        "  - {name: at, type: time}\n  - {name: customer_id, type: long}\n  fk_constraints:\n"
                        "  - {parent_table: customers, columns: [customer_id], parent_columns: [id]}\n")
            schema_document.model_schema(SimpleNamespace(s=parse("--engine", "db2"), file=lambda n: os.path.join(w, n),
                                            write=lambda n, t: open(os.path.join(w, n), "w").write(t)), 1)
            self.assertEqual(open(os.path.join(w, "schema-1.tsv")).read().splitlines()[:2],
                             ["ORDERS\t1\tID\tBIGINT\t1", "ORDERS\t2\tAT\tSTRING\t0"])
            with open(os.path.join(w, "schema-1.yaml")) as f:
                fk = yaml.safe_load(f)["tables"][0]["fk_constraints"][0]
            self.assertEqual(fk, {"parent_table": "CUSTOMERS", "columns": ["CUSTOMER_ID"], "parent_columns": ["ID"]})

    def test_counts_unquoted_named_as_the_source_names_them(self):   # its snapshot files' names
        from types import SimpleNamespace
        seen = []
        v = SimpleNamespace(s=parse("--engine", "db2"), model_tables=[{"name": "orders"}], tables=["ORDERS"],
                            db=None, src_on=lambda db, q, srcq: seen.append(q) or "TBL\tN\nORDERS\t3\n")
        set_sources(v)
        self.assertEqual(harness_run.counts(v), [("ORDERS", 3)])
        self.assertEqual(seen[0], "SELECT 'ORDERS' AS tbl, COUNT(*) AS n FROM orders;\n")

    def test_export_py_in_its_schema_of_lfcdb(self):
        import base64
        import io
        import tarfile
        from types import SimpleNamespace

        from zerobus_debezium import source
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tf:
            ti = tarfile.TarInfo("./ORDERS.csv")
            ti.size = 4
            tf.addfile(ti, io.BytesIO(b"1,a\n"))
        cmds = []

        def go(cmd, input=None):
            cmds.append(cmd)
            return base64.b64encode(buf.getvalue()).decode() if cmd.startswith("tar ") else ""
        with tempfile.TemporaryDirectory() as w:
            s = parse("--engine", "db2", "--silver", "merge")
            self.assertTrue(harness_run.exports_later(SimpleNamespace(s=s)))   # Debezium first: nothing writes before round 1
            v = SimpleNamespace(s=s, r=run_of("db2"), go=go, rd="/h", dbs=[SimpleNamespace(i=1, database="d1", schema="D1")],
                                tables=["ORDERS"], destp={1: "db21.D1"}, file=lambda n: os.path.join(w, n))
            set_sources(v)
            snapshot_export.export_csv(v)
            self.assertIn("pip install -q --disable-pip-version-check ibm-db", cmds[0])
            self.assertIn("python /dg/export.py db2 D1 --host db2 --user db2inst1 --database LFCDB --password-file "
                          "/pw --tables ORDERS --out /out", cmds[0])
            self.assertTrue(os.path.isfile(os.path.join(w, "snap", "ORDERS", "db21.D1", "ORDERS.csv")))

    def test_history_reads_lfc_audit_and_orders_by_its_lsn(self):
        from types import SimpleNamespace
        got = []
        v = SimpleNamespace(s=parse("--engine", "db2"), use=lambda i: self.fail("v.use from a thread"),
                            dbs=[SimpleNamespace(i=1, database="d1", schema="D1")],
                            r=SimpleNamespace(sql=lambda q, db, sch: got.append((db, sch, q)) or "h\n"),
                            write=lambda n, t: None)
        set_sources(v)
        run_claims.feeds(v)
        self.assertEqual(got[0][:2], ("d1", "D1"))
        self.assertIn("FROM lfc_audit ORDER BY seq", got[0][2])
        e, seqx, replay = harness_run.ordering("db2")
        self.assertEqual((e.seq, replay), ("db2_lsn", 0))   # a replay keeps its change_lsn
        self.assertEqual(harness_run.LOGIN["db2"], ("db2inst1", 50000))

    def test_capture_setup_checks_its_backup_and_bounds_dbsetup(self):   # a backup pending made dbsetup.sh wait forever
        from zerobus_debezium import engines
        guard = next(t for k, t in engines.get("db2").capture({"user": "db2inst1"}, "S", ["T"], restart=True)
                     if "bash /asncdctools/src/dbsetup.sh" in t)
        self.assertLess(guard.index("db2 terminate"), guard.index("db2 backup db LFCDB"))
        self.assertIn("LFCDB backup failed", guard)
        self.assertIn("timeout 900 bash /asncdctools/src/dbsetup.sh LFCDB", guard)


class Informix(unittest.TestCase):
    def test_merge_runs_with_files_the_models_schema_and_three_rounds(self):
        s = parse("--engine", "informix", "--silver", "merge")
        self.assertEqual((s.snap, s.schema_via, s.rounds, s.before), ("files", "volume", "3", False))
        self.assertEqual(vm.refuse(s), "")
        self.assertIn("SNAP=remote_query", vm.refuse(parse("--engine", "informix", "--silver", "merge",
                                                           "--snap", "remote_query")))
        self.assertIn("--schema-via volume", vm.refuse(parse("--engine", "informix", "--silver", "merge",
                                                             "--schema-via", "connection")))
        self.assertIn("BEFORE", vm.refuse(parse("--engine", "informix", "--silver", "merge", "--before")))
        self.assertIn("ROUNDS=3", vm.refuse(parse("--engine", "informix", "--silver", "merge", "--rounds", "5")))

    def fake(self, w, engine="informix"):
        from types import SimpleNamespace
        return SimpleNamespace(s=parse("--engine", engine), file=lambda n: os.path.join(w, n),
                               write=lambda n, t: open(os.path.join(w, n), "w").write(t))

    def test_schema_is_the_model_in_lower_case(self):
        with tempfile.TemporaryDirectory() as w:
            with open(os.path.join(w, "shaped.yaml"), "w") as f:
                f.write("tables:\n- name: Orders\n  columns:\n  - {name: ID, type: long, primary_key: true}\n"
                        "  - {name: At, type: time, precision: 6}\n")
            schema_document.model_schema(self.fake(w), 1)
            self.assertEqual(open(os.path.join(w, "schema-1.tsv")).read(), "orders\t1\tid\tBIGINT\t1\norders\t2\tat\tSTRING\t0\n")
            self.assertIn("precision: 0", open(os.path.join(w, "schema-1.yaml")).read())

    def test_counts_name_tables_unquoted(self):   # "x" is a string to Informix (no DELIMIDENT)
        from types import SimpleNamespace
        seen = []
        v = SimpleNamespace(s=parse("--engine", "informix"), model_tables=[{"name": "orders"}], tables=["orders"],
                            db=None, src_on=lambda db, q, srcq: seen.append(q) or "tbl\tn\norders\t3\n")
        set_sources(v)
        self.assertEqual(harness_run.counts(v), [("orders", 3)])
        self.assertIn("COUNT(*) AS n FROM orders;", seen[0])

    def test_csv_snapshot_once_debezium_streams_in_silvers_layout(self):
        import base64
        import io
        import tarfile
        from types import SimpleNamespace

        from zerobus_debezium import source
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tf:
            for name in ("./orders.csv", "./customers.csv"):
                data = b"1,a\n"
                ti = tarfile.TarInfo(name)
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))
        cmds = []

        def go(cmd, input=None):
            cmds.append(cmd)
            return base64.b64encode(buf.getvalue()).decode() if cmd.startswith("tar ") else ""
        with tempfile.TemporaryDirectory() as w:
            s = parse("--engine", "informix", "--silver", "merge")
            self.assertTrue(harness_run.exports_later(SimpleNamespace(s=s)))
            snapshot_export.export_snapshot(SimpleNamespace(s=s, src=lambda q: self.fail("not before the producers")))
            v = SimpleNamespace(s=s, r=run_of("informix"), go=go, rd="/h", dbs=[SimpleNamespace(i=1, database="d1", schema="informix")],
                                tables=["customers", "orders"],
                                destp={1: "informix1.informix"}, file=lambda n: os.path.join(w, n))
            set_sources(v)
            snapshot_export.export_csv(v)
            self.assertIn("python /dg/export.py informix d1 --host ifx --user informix --server informix "
                          "--password-file /pw --tables customers,orders --out /out", cmds[0])
            self.assertNotIn("--sessions", cmds[0])   # fill.py's own
            self.assertIn("-v /h/snap/1:/out:Z", cmds[0])
            self.assertTrue(os.path.isfile(os.path.join(w, "snap", "orders", "informix1.informix", "orders.csv")))

    def test_history_reads_lfc_audit_without_changing_the_current_source(self):
        from types import SimpleNamespace
        got, wrote = [], {}
        v = SimpleNamespace(s=parse("--engine", "informix"), use=lambda i: self.fail("v.use from a thread"),
                            dbs=[SimpleNamespace(i=1, database="d1", schema="informix")],
                            r=SimpleNamespace(sql=lambda q, db, sch: got.append((db, sch, q)) or "h\n"),
                            write=lambda n, t: wrote.update({n: t}))
        set_sources(v)
        run_claims.feeds(v)
        self.assertEqual(got[0][:2], ("d1", "informix"))
        self.assertIn("NVL(row_data, 'null')", got[0][2])
        self.assertIn("FROM lfc_audit ORDER BY seq", got[0][2])

    def test_ordered_by_change_lsn_with_no_replay_window(self):
        e, seqx, replay = harness_run.ordering("informix")
        self.assertEqual((e.seq, seqx, replay), ("ifx_lsn", "value:source:change_lsn::BIGINT", 0))
        self.assertEqual(e.include("informix", ["a", "b"], "d1"), "d1.informix.a,d1.informix.b")

    def test_snapshot_intake_reads_export_csv(self):
        import json
        self.assertEqual(json.loads(harness_run.CSV), {"nullValue": "\\N", "escape": '"', "multiLine": "true"})


class GoldByValue(unittest.TestCase):
    """Gold's rows compared by their numbers' values: a client prints a number its own way."""

    def test_sqlcmd_and_sqlplus_against_databricks(self):
        src = "2\tr1\tsilver\t1\t.05\n6\trc\trc\t0\t0"            # sqlcmd's .05, SQL*Plus' 0
        gold = "2\tr1\tsilver\t1\t0.05\n6\trc\trc\t0\t0.00"     # DECIMAL(12,2)
        self.assertEqual(harness_run.sorted_lines(harness_run.by_value(src)), harness_run.sorted_lines(harness_run.by_value(gold)))
        self.assertEqual(harness_run.by_value("0002c81e\t1E5\t-.5\t10"), "0002c81e\t1E5\t-0.5\t10")   # text as it is
        self.assertNotEqual(harness_run.by_value("1\t0.05"), harness_run.by_value("1\t0.5"))

    def test_the_query_reaches_the_client_with_a_newline(self):   # Oracle's sq.sh appends EXIT on the next line
        got = []
        r = run_of("oracle")
        r.go = lambda cmd, input=None: got.append(input) or ""
        r.sql("SELECT 1 FROM dual;", "shop1", "SHOP1", "srcq")
        r.sql("SELECT 2 FROM dual;\n", "shop1", "SHOP1")
        self.assertEqual(got, ["SELECT 1 FROM dual;\n", "SELECT 2 FROM dual;\n"])


class TsvOf(unittest.TestCase):
    def test_types_and_keys(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
            f.write("tables:\n- name: t\n  columns:\n  - {name: id, type: long, primary_key: true}\n"
                    "  - {name: amount, type: decimal, precision: 12, scale: 2}\n  - {name: note, type: varchar}\n")
        self.assertEqual(harness_run.tsv_of(f.name), "t\t1\tid\tBIGINT\t1\nt\t2\tamount\tDECIMAL(12,2)\t0\nt\t3\tnote\tSTRING\t0\n")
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


def fake_vm(work, nsrc=1, engine="cockroachdb", args=()):
    """What the silver steps read of a run: its files, names, sources and a warehouse that records its SQL."""
    from types import SimpleNamespace
    from zerobus_debezium import names
    destp = {i: {"postgres": f"pg{i}.rlee_pg_shop_1764400000_{i}",
                 "mysql": f"mysql{i}.rlee_mysql_shop_1764400000_{i}",
                 "oracle": f"oracle{i}.SHOP{i}"}.get(engine, f"crdb{i}.public")
             for i in range(1, nsrc + 1)}
    with open(os.path.join(work, "schema.yaml"), "w") as f:
        f.write("tables:\n- name: customers\n  columns:\n  - {name: id, type: long, primary_key: true}\n"
                "  - {name: tier, type: string}\n  - {name: lfc_r4, type: string, default: \"'none'\"}\n"
                "- name: notes\n  columns:\n  - {name: text, type: string}\n")
    with open(os.path.join(work, "_snapshot.tsv"), "w") as f:
        f.write(f"customers\t{destp[1]}\ttable\t5\n")
    seen = []
    wh = SimpleNamespace(sql=lambda q, **kw: seen.append(q))
    e, seqx, replay = harness_run.ordering(engine)
    v = SimpleNamespace(
        s=parse("--engine", engine, "--silver", "merge", *args), n=names.of("rlee", engine, "shop", 1764400000),
        e=e, seqx=seqx, replay=replay, destp=destp, tables=["customers", "notes"],
        moved={}, view_cols=None, hs=HIST_SUFFIX,
        log_table="`c`.rlee_crdb_shop_dbz_1764400000.cdc_log", T="`c`.rlee_crdb_shop_dbz_1764400000", wh=wh,
        dbs=[SimpleNamespace(i=i, t_ns=1764400000123456789) for i in range(1, nsrc + 1)],
        file=lambda n: os.path.join(work, n), read=lambda n: open(os.path.join(work, n)).read())
    set_sources(v)
    return v, seen


class Silver(unittest.TestCase):
    def test_sources_yaml_says_how_each_snapshot_was_taken(self):
        import yaml
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, engine="postgres", args=("--snap", "files"))
            set_sources(v)
            v.dbs[0].database = "shop_1"
            (src,) = yaml.safe_load(snapshot_tables.sources_yaml(v))["sources"]
            self.assertEqual(src["snapshot_method"], "volume")   # the registry's name for --snap files
            self.assertEqual((src["prefix"], src["replays_ns"], src["before"]), (v.destp[1], 0, False))

    def test_sources_typed_by_the_union_with_defaults_drift_and_replays(self):
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w)
            set_sources(v)
            c = change_sources.sources(v, 1)["customers"]
            self.assertEqual((c.destination, c.keys, c.columns), ("crdb1.public.customers", ["id"],
                             {"id": "BIGINT", "tier": "STRING", "lfc_r4": "STRING"}))
            self.assertEqual((c.cast, c.defaults, c.replays_ns), ("TRY_CAST", {"lfc_r4": "'none'"}, harness_run.REPLAY_NS))
            v.moved["customers"] = "`c`.s.cdc_log_customers"
            self.assertEqual(change_sources.sources(v, 1)["customers"].fq, "`c`.s.cdc_log_customers")   # its own log after a move
            snap = snapshot_tables.snapshots(v, 1)
            self.assertEqual(snap["customers"]["snapshot_table"], "`c`.`rlee_crdb_shop_dbz_1764400000_snap1`.`customers`")
            self.assertIsNone(snap["notes"]["snapshot_table"])   # no rows at T: the log alone
            self.assertEqual(snap["notes"]["position"].value, "1764400000123456789")

    def test_a_shared_snapshot_needs_silver_a_group(self):
        from zerobus_debezium import settings
        for bad in (("--silver-by", "source"), ("--snap", "remote_query"), ("--silver", "pipeline")):
            s = parse("--engine", "sqlserver", "--silver", "merge", "--snap", "files", "--shared-snapshot", "--nsrc",
                      "2", *bad)   # by_group's settings otherwise: each refused for its own
            self.assertIn("SHARED_SNAPSHOT", settings.check(s), bad)
        ok = parse("--engine", "sqlserver", "--silver", "merge", "--snap", "files", "--shared-snapshot", "--nsrc", "2")
        self.assertNotIn("SHARED_SNAPSHOT", settings.check(ok))

    def test_a_reload_needs_a_shared_snapshot_and_round_3(self):
        from zerobus_debezium import settings
        base = ("--engine", "sqlserver", "--silver", "merge", "--snap", "files", "--nsrc", "2")
        for bad in (("--reload-source", "2", "--phase", "3"),   # no shared snapshot
                    ("--shared-snapshot", "--reload-source", "2", "--phase", "2"),   # no round after it
                    ("--shared-snapshot", "--reload-source", "3", "--phase", "3")):   # no source 3
            self.assertIn("RELOAD_SOURCE", settings.check(parse(*base, *bad)), bad)
        ok = settings.check(parse(*base, "--shared-snapshot", "--reload-source", "2", "--phase", "3"))
        self.assertNotIn("RELOAD_SOURCE", ok or "")

    def test_a_reload_swaps_one_source_and_moves_its_position_back(self):
        import json
        import subprocess
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, nsrc=2, args=("--snap", "files", "--shared-snapshot", "--reload-source", "2",
                                            "--phase", "3"))
            set_sources(v)
            p1, p2 = v.destp[1], v.destp[2]
            seen, claims = [], []
            pos = json.dumps({p1: "100", p2: "300"})

            def sql(q):
                seen.append(q)
                rows = ([("s", "_latest_merged_0")] if q.startswith("SHOW TABLES") else [(4,)] if q.startswith("DELETE")
                        else [("_latest_merged_0", pos)] if q.startswith("SELECT target") else [])
                return SimpleNamespace(collect=lambda: rows)
            v.wh = SimpleNamespace(sql=sql, id="wh1")
            v.vol, v.extra = "/Volumes/c/s/v", {}
            v.reload_db = SimpleNamespace(i=2, t_ns=200, t_hlc="T'")
            v.dbs[1].t_hlc = "T"
            out = "".join(json.dumps({"source": p2, "table": f"`c`.`s_snap`.`{t}`", "rows": 6, "deleted": 5,
                                      "others": 9, "others_before": 9}) + "\n" for t in v.tables)
            v.py = lambda *a, **k: (seen.append(a), subprocess.CompletedProcess(a, 0, out, ""))[1]
            v.claim = lambda name, ok, text: claims.append((name, ok, text))
            round_steps.reload(v)
            intake = next(x for x in seen if isinstance(x, tuple))
            self.assertIn("--replace", intake)
            self.assertIn(f"{v.vol}/reload", intake)
            self.assertIn(f"DELETE FROM {v.T}.`_latest_merged_0` WHERE destination LIKE '{p2}.%'", seen)
            upd = next(q for q in seen if isinstance(q, str) and q.startswith("UPDATE"))
            moved = json.loads(upd.split("THEN '")[1].split("' END")[0])
            self.assertEqual(moved, {p1: "100", p2: position_of(v.e.seq, 200)})   # only source 2's, back to T'
            self.assertEqual(v.dbs[1].t_ns, 200)   # its floor: T'
            self.assertEqual(claims[-1][:2], ("reload-2", True), claims)
            self.assertIn("4 merged rows deleted", claims[-1][2])

    def test_synthetic_sources_take_sql_servers_shape_and_two_rounds(self):
        from zerobus_debezium import settings
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--synth")
        self.assertNotIn("SYNTH", settings.check(parse(*base, "--phase", "2")) or "")
        for bad in (("--phase", "3"),
                    ("--phase", "2", "--snap", "qbc")):
            self.assertIn("SYNTH", settings.check(parse(*base, *bad)) or "", bad)

    def test_synthetic_sources_from_the_model_at_its_scale(self):
        from zerobus_debezium import synth_source
        model = [{"name": "exchange", "row_count": 4, "columns": [
                     {"name": "ex_id", "type": "char", "length": 6, "primary_key": True},
                     {"name": "ex_name", "type": "varchar", "length": 100, "generation": {"x": 1}}]},
                 {"name": "trade", "row_count_per_sf": 3338760, "columns": [
                     {"name": "t_id", "type": "long", "primary_key": True},
                     {"name": "t_price", "type": "decimal", "precision": 8, "scale": 2}]}]
        self.assertEqual(synth_source.rows_at(model, 0.001), {"exchange": 4, "trade": 3339})   # TPC-E's real counts
        tables = synth_source.canonical(model)
        self.assertEqual(tables[0]["columns"], [{"name": "ex_id", "type": "char", "primary_key": True},
                                                {"name": "ex_name", "type": "string"}])   # varchar: string; no rules
        self.assertEqual(tables[1]["columns"][1], {"name": "t_price", "type": "decimal", "precision": 8, "scale": 2})

    def test_a_shape_sizes_copies_and_pads_the_models_tables(self):
        from zerobus_debezium import settings, synth_source
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2")
        self.assertFalse(settings.check(parse(*base, "--synth", "--synth-shape", "s.tsv")))
        for bad in (("--synth-shape", "s.tsv"), ("--synth", "--synth-shape", "s.tsv", "--synth-rows", "r.tsv")):
            self.assertIn("SYNTH_SHAPE", settings.check(parse(*base, *bad)) or "", bad)
        with tempfile.TemporaryDirectory() as w:
            f = os.path.join(w, "s.tsv")
            with open(f, "w") as out:
                out.write("\t".join(synth_source.SHAPE) + "\n" + "trade\ttrade\t500\t300\t200\t10\t0\t4\n"
                          "trade_2\ttrade\t50\t100\t0\t0\t2\t0\n")
            shape = synth_source.read_shape(f)
            with open(f, "w") as out:
                out.write("table\trows\n")
            with self.assertRaises(ValueError):
                synth_source.read_shape(f)
        self.assertEqual(shape["trade"], {"like": "trade", "rows": 500, "row_bytes": 300, "pad": 200, "creates": 10,
                                          "snapshot_updates": 0, "recent_updates": 4})
        model = [{"name": "trade", "row_count_per_sf": 3, "columns": [{"name": "t_id", "type": "bigint",
                                                                       "primary_key": True}]}]
        got = synth_source.shaped(model, shape)
        self.assertEqual([t["name"] for t in got], ["trade", "trade_2"])
        self.assertEqual(synth_source.rows_at(got, 0.001), {"trade": 500, "trade_2": 50})
        self.assertEqual([c["name"] for c in got[0]["columns"]], ["t_id", "pad"])   # a pad: its column
        self.assertEqual([c["name"] for c in got[1]["columns"]], ["t_id"])
        with self.assertRaises(ValueError):
            synth_source.shaped(model, {"x": {**shape["trade"], "like": "nope"}})

    def test_heavy_synthetic_rounds_are_settings_with_synth_only(self):
        from unittest import mock

        from zerobus_debezium import settings
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2")
        heavy = ("--synth-rounds", "5", "--synth-creates", "300", "--synth-recent-updates", "100",
                 "--silver-optimize-every", "2", "--silver-cluster", "--silver-history-ends")
        self.assertFalse(settings.check(parse(*base, "--synth", *heavy)))
        self.assertTrue(parse(*base, "--synth", *heavy).silver_history_ends)
        import lfc_log_silver.history
        self.assertIs(silver_history, lfc_log_silver.history)   # what main sets ENDS on: the module, not vm.history
        for bad in (heavy[:2], ("--synth", "--synth-rounds", "1"), ("--synth", "--synth-creates", "1000")):
            self.assertIn("SYNTH_ROUNDS", settings.check(parse(*base, *bad)) or "", bad)
        from types import SimpleNamespace
        v = SimpleNamespace(s=parse(*base, "--synth", *heavy[:2]))   # what silver_rounds reads: the settings
        set_sources(v)
        ran = []
        with mock.patch.multiple(round_steps, silver_round1=lambda v: ran.append(1), silver_round2=lambda v: ran.append(2), synth_round=lambda v, k: ran.append(k), round_trace=lambda v, name: contextlib.nullcontext()), mock.patch.multiple(run_claims, settle=lambda v: None):
            round_steps.silver_rounds(v)
        self.assertEqual(ran, [1, 2, 3, 4, 5])

    def test_a_synthetic_source_master_writes_only_the_sources_it_lacks(self):
        from unittest import mock

        from lfc_change_source import synth_sql
        from zerobus_debezium import settings, synth_source
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2")
        self.assertFalse(settings.check(parse(*base, "--synth", "--synth-master", "c.masters")))
        for bad in (("--synth-master", "c.masters"), ("--synth", "--synth-master", "c")):   # no --synth; no schema
            self.assertIn("SYNTH_MASTER", settings.check(parse(*base, *bad)) or "", bad)
        spec = synth_sql.Spec({"customers": [{"name": "id", "type": "long", "primary_key": True},
                                             {"name": "tier", "type": "string"}]}, {"customers": 5}, ["a", "b"])
        key = synth_source.master_key(spec, "tpce", 0.001)
        self.assertTrue(key.startswith("tpce-sf0.001-"))
        self.assertEqual(key, synth_source.master_key(synth_sql.Spec(spec.tables, spec.rows, ["x"]), "tpce", 0.001))
        for other in (synth_sql.Spec(spec.tables, spec.rows, ["a"], seed=1),          # another seed
                      synth_sql.Spec(spec.tables, {"customers": 6}, ["a"])):          # other rows
            self.assertNotEqual(key, synth_source.master_key(other, "tpce", 0.001))
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, nsrc=2, engine="sqlserver", args=("--one-database", "--snap", "files", "--synth", "--synth-master",
                                                                               "c.masters", "--nsrc", "2"))
            set_sources(v)
            v.model_tables = [{"name": "customers", "row_count": 5, "columns": [
                {"name": "id", "type": "long", "primary_key": True}]}]
            v.write, v.link, v.me, v.api = (lambda *a: None), (lambda *a: None), "me", mock.Mock(host="h")
            v.vol = "/Volumes/c/run/snapshot"
            claims, observed = [], []
            v.claim = lambda name, ok, text: claims.append((name, ok, text))
            v.observe = lambda name, text: observed.append(text)
            asked = []

            def q(sql):
                asked.append(sql)
                return [("customers", v.destp[1])] if "synth_done" in sql else []   # source 1's: in the master
            v.q = q
            with mock.patch.object(synth_source, "uc"), mock.patch.object(synth_source, "zerobus_log_sql",
                                                                          return_value=[]):
                synth_source.setup(v)
            at = v.snap_root
            self.assertTrue(at.startswith(f"/Volumes/c/masters/synth/{v.s.model}-sf0.001-"), at)
            writes = [x for x in seen if x.startswith("INSERT OVERWRITE DIRECTORY")]
            self.assertEqual(len(writes), 1)   # source 2's only
            self.assertIn(f"{at}/customers/{v.destp[2]}", writes[0])
            done = [x for x in seen if x.startswith("INSERT INTO `c`.`masters`.synth_done")]
            self.assertEqual(len(done), 1)
            self.assertIn(f"'customers', '{v.destp[2]}'", done[0])
            self.assertEqual(claims[-1][:2], ("snapshot-in-volume", True), claims)
            self.assertIn("recorded whole in the master's synth_done", claims[-1][2])
            self.assertFalse([x for x in asked if "binaryFile" in x])   # no listing of the master's files
            self.assertIn("1 of 2 table-source folders from source master", observed[-1])

    def test_synthetic_sources_through_gateways_staging(self):
        from types import SimpleNamespace
        from unittest import mock

        from lfc_change_source.gateway_log import GatewayLog
        from zerobus_debezium import settings, synth_source
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2",
                "--nsrc", "3")
        gw = ("--synth", "--synth-producer", "gateway", "--synth-gateways", "2")
        self.assertFalse(settings.check(parse(*base, *gw)))
        for bad in (gw[1:], (*gw[:-1], "4"), (*gw, "--log-partition", "table"), ("--synth", "--synth-gateways", "2"),
                    ("--synth", "--synth-producer", "kafka")):
            self.assertIn("SYNTH_PRODUCER", settings.check(parse(*base, *bad)) or "", bad)
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, nsrc=3, engine="sqlserver", args=("--one-database", "--snap", "files", *gw, "--nsrc", "3"))
            set_sources(v)
            seen, put = [], []

            def sql(q, **kw):
                seen.append(q)
                return SimpleNamespace(collect=lambda: [])
            v.wh = SimpleNamespace(sql=sql)
            v.model_tables = [{"name": "customers", "row_count": 5, "columns": [
                {"name": "id", "type": "long", "primary_key": True}, {"name": "tier", "type": "string"}]}]
            v.write = lambda name, text: open(os.path.join(w, name), "w").write(text)   # schema.yaml: sources() reads it
            v.link, v.me, v.api, v.vol = (lambda *a: None), "me", mock.Mock(host="h"), "/V"
            v.claim = v.observe = lambda *a: None
            v.upload = lambda p, b: put.append(p)
            v.q = lambda q: []
            with mock.patch.object(synth_source, "uc"):
                synth_source.setup(v)
            self.assertEqual(v.destp, {i: f"{v.n.model}.{v.n.database(i)}" for i in (1, 2, 3)})   # <database>.<schema>
            self.assertEqual(v.e.seq, "gateway_cursor")
            self.assertFalse([q for q in seen if "target_table" in q])   # no Zerobus log: the landed log's
            self.assertTrue([q for q in seen if q.startswith(f"CREATE TABLE IF NOT EXISTS {v.log_table}") and "gateway" in q])
            roots = [r for r, _ in synth_source.gateways(v).values()]
            self.assertEqual([s for _, s in synth_source.gateways(v).values()], [[0, 2], [1]])   # source i on (i-1) % 2
            self.assertEqual(sorted({p.split("/metadata/")[0] for p in put}), sorted(roots))   # each in its own staging
            self.assertEqual(len(put), 3)   # a schema file a source's table
            seen.clear()
            source_changes.round_(v, 1)
            dirs = sorted(q.split("'")[1] for q in seen if q.startswith("INSERT OVERWRITE DIRECTORY"))
            self.assertEqual(dirs, sorted(f"{r}/cdc/r000001-0000" for r in roots))
            self.assertEqual(sorted(v.gateway_keys), sorted(synth_source.gateways(v)))   # each gateway's keys, once
            self.assertEqual(len([q for q in seen if q.startswith(f"COPY INTO {v.log_table}")]), 2)   # a gateway each
            src = change_sources.sources(v, 3)["customers"]
            self.assertIsInstance(src, GatewayLog)
            self.assertEqual(src.destination, f"{v.destp[3]}.customers")
            self.assertEqual(snapshot_tables.t_position(v, 1), f"{v.dbs[0].t_ns:020d}")   # T as the cursor's text

    def test_a_synth_engine_is_an_engine_and_reaches_the_spec(self):
        from types import SimpleNamespace

        from lfc_change_source import synth_sql
        from zerobus_debezium import settings, synth_source
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2")
        self.assertFalse(settings.check(parse(*base, "--synth", "--synth-engine", "postgresql",
                                              "--synth-position", "lsn")))
        for bad in (("--synth", "--synth-engine", "db3"), ("--synth-engine", "mysql"),
                    ("--synth", "--synth-engine", "sqlserver", "--synth-producer", "gateway", "--synth-capture", "split")):
            self.assertIn("SYNTH_ENGINE", settings.check(parse(*base, *bad)) or "", bad)
        s = parse(*base, "--synth", "--synth-engine", "oracle", "--synth-position", "scn_rs")
        spec = synth_sql.Spec({"t": [{"name": "id", "type": "long", "primary_key": True}]}, {"t": 1}, ["a.b.c"])
        got = synth_source.shaped_spec(SimpleNamespace(s=s), spec)
        self.assertEqual((got.engine, got.position), ("ORACLE", "scn_rs"))

    def test_a_split_capture_is_ct_for_the_tables_that_dont_grow(self):
        from types import SimpleNamespace

        from lfc_change_source import synth_sql
        from zerobus_debezium import settings, synth_source
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2",
                "--synth")
        self.assertFalse(settings.check(parse(*base, "--synth-producer", "gateway", "--synth-capture", "split")))
        for bad in (("--synth-capture", "split"), ("--synth-producer", "gateway", "--synth-capture", "both")):
            self.assertIn("SYNTH_CAPTURE", settings.check(parse(*base, *bad)) or "", bad)   # Debezium: CDC only
        key = [{"name": "id", "type": "long", "primary_key": True}]
        spec = synth_sql.Spec({"trade": key, "customer": key, "notes": [{"name": "x", "type": "string"}]},
                              {"trade": 9, "customer": 9, "notes": 9}, ["a.b"],
                              changes={"trade": (300, 0, 87), "customer": (0, 69, 0), "notes": (0, 1, 0)})
        how = lambda c: synth_source.captures(SimpleNamespace(s=SimpleNamespace(synth_capture=c)), spec)  # noqa: E731
        self.assertEqual(how("split"), {"customer": "ct"})   # trade grows: CDC; notes has no key: CDC
        self.assertEqual(how("ct"), {"trade": "ct", "customer": "ct"})
        self.assertEqual(how("cdc"), {})

    def test_the_runs_sources_say_each_step_that_differs_by_them(self):
        from types import SimpleNamespace
        from unittest import mock
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2")
        real, synth = SimpleNamespace(s=parse(*base)), SimpleNamespace(s=parse(*base, "--synth", "--synth-rounds", "4"))
        set_sources(real)
        set_sources(synth)
        self.assertIs(harness_run.sources_of(real), run_sources.VM_SOURCES)
        self.assertIs(harness_run.sources_of(synth), run_sources.SYNTH_SOURCES)
        steps = [{n for n in vars(c) if not n.startswith("_")} for c in (run_sources.VmSources, run_sources.SynthSources)]
        self.assertEqual(steps[0], steps[1])   # each its own every step: none inherited from the other
        self.assertTrue(harness_run.sources_of(real).on_vm)
        self.assertFalse(harness_run.sources_of(synth).on_vm)
        self.assertEqual(harness_run.sources_of(real).later_rounds(real), [])
        self.assertEqual([n for n, _ in harness_run.sources_of(synth).later_rounds(synth)], ["round-3", "round-4"])
        ran = []
        with mock.patch.multiple(run_sources, vm_run=lambda v, do: ran.append("vm"), synth_run=lambda v, do: ran.append("synth")), mock.patch.multiple(source_changes, vm_round=lambda v, n, p: ran.append(f"vm {n}"), synth_round_=lambda v, n, p: ran.append(f"synth {n}")):
            for v in (real, synth):
                harness_run.sources_of(v).run(v, {})
                harness_run.sources_of(v).round_(v, 2, "before")
        self.assertEqual(ran, ["vm", "vm 2", "synth", "synth 2"])   # the module's functions, patched: by name

    def test_synthetic_settings_shape_the_spec_and_are_checked(self):
        from types import SimpleNamespace

        from lfc_change_source import synth_sql
        from zerobus_debezium import synth_source
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2",
                "--synth")
        ok = parse(*base, "--synth-head", "40", "--synth-replay", "20", "--synth-txn", "a,b", "--synth-hot-keys", "2",
                   "--synth-hot-share", "80", "--synth-busy", "c:5", "--synth-position", "binlog", "--before")
        self.assertFalse(settings.check(ok))
        key = [{"name": "id", "type": "long", "primary_key": True}]
        spec = synth_source.shaped_spec(SimpleNamespace(s=ok), synth_sql.Spec({"a": key, "b": key, "c": key},
                                                                                {"a": 9, "b": 9, "c": 9}, ["x.y"]))
        self.assertEqual((spec.txn, spec.hot_keys, spec.hot_share, spec.position, spec.before),
                         (("a", "b"), 2, 80, "binlog", True))
        self.assertEqual(spec.changes, {"c": (3, 5, 0)})   # c's snapshot updates 5 times the others'
        self.assertEqual(synth_source.landing(SimpleNamespace(s=ok)), synth_source.Landing(1, 0, 40, 20))
        for bad, word in ((("--synth-head", "40", "--synth-producers", "2"), "SYNTH_HEAD"),
                          (("--synth-position", "nope"), "SYNTH_POSITION"),
                          (("--synth-hot-keys", "2"), "SYNTH_HOT_KEYS"),
                          (("--synth-busy", "c"), "SYNTH_BUSY"),
                          (("--synth-head", "40", "--synth-producer", "gateway"), "SYNTH_HEAD")):
            self.assertIn(word, settings.check(parse(*base, *bad)) or "", bad)
        self.assertIn("SYNTH_TXN", settings.check(parse(*base[:-1], "--synth-txn", "a")) or "")   # needs --synth
        late = SimpleNamespace(s=parse(*base, "--synth-late", "30"))
        set_sources(late)
        self.assertFalse(settings.check(late.s))
        self.assertEqual((synth_source.landing(late).late, synth_source.lookback(late)), (30, synth_sql.ROUND_SPAN))
        self.assertEqual(synth_source.lookback(SimpleNamespace(s=ok)), 0)
        for bad in (("--synth-late", "30", "--synth-head", "50"), ("--synth-late", "30", "--synth-position", "hlc")):
            self.assertIn("SYNTH_LATE", settings.check(parse(*base, *bad)) or "", bad)
        with self.assertRaises(ValueError):   # a busy table can't be one of the transaction's
            synth_source.shaped_spec(SimpleNamespace(s=parse(*base, "--synth-txn", "*", "--synth-busy", "a:2")), spec)

    def test_the_bisection_reads_synthetic_sources_on_the_warehouse(self):   # no VM to ssh to
        from types import SimpleNamespace
        from unittest import mock

        from lfc_medallion import checksum
        base = ("--engine", "sqlserver", "--one-database", "--silver", "merge", "--snap", "files", "--phase", "2")
        db = SimpleNamespace(i=1, database="d", schema="s")
        cols = [{"name": "id", "type": "int", "primary_key": True}]
        sides = []
        for args in (base, (*base, "--synth")):
            v = SimpleNamespace(s=parse(*args), T="c.s", destp={1: "a.b"}, q=lambda q: [], use=mock.Mock(),
                                src=mock.Mock(side_effect=OSError("no VM")), synth_round=2)
            set_sources(v)
            with mock.patch.object(harness_run, "schema_tables", return_value=[{"name": "t", "columns": cols}]), \
                    mock.patch.object(run_claims, "digest_spec", return_value=[{"name": "id", "type": "int"}]), \
                    mock.patch.object(synth_source, "expected_sql", return_value="SELECT 1") as exp, \
                    mock.patch.object(synth_source, "landing",
                                      return_value=SimpleNamespace(complete_sql=lambda n, ev: f"e.round <= {n - 1}")), \
                    mock.patch.object(checksum, "diff", side_effect=lambda spec, keys, a, b: sides.append(a) or
                                      {"counts": {}, "missing": [], "extra": [], "changed": [], "buckets": [],
                                       "depth": 0, "queries": 1}):
                self.assertIn("rows and digest differ", run_claims.offending(v, db, "t"))
            if "--synth" in args:
                exp.assert_called_once_with(v, "t", "e.round <= 1")   # the complete position's events
                v.use.assert_not_called()
            else:
                self.assertEqual([c.args for c in v.use.call_args_list], [(1,), (1,)])   # db's, then the first again
        self.assertEqual(sides[0][:3], ("sqlserver", "[t]", ""))
        self.assertEqual(sides[1][:3], ("databricks", "(SELECT 1) e", "_source = 'a.b'"))

    def test_a_synthetic_round_writes_the_manifests_the_check_reads(self):
        import json
        from types import SimpleNamespace

        from lfc_change_source import synth_sql
        from zerobus_debezium import synth_source
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, nsrc=2, engine="sqlserver", args=("--one-database", "--snap", "files", "--synth", "--nsrc", "2"))
            set_sources(v)
            v.synth = synth_sql.Spec({"customers": [{"name": "id", "type": "long", "primary_key": True}]},
                                     {"customers": 5}, [v.destp[1], v.destp[2]])
            v.tables = ["customers"]
            v.write = lambda name, text: open(os.path.join(w, name), "w").write(text)
            v.q = lambda q: [(0, "customers", "create", 4), (1, "customers", "create", 4), (1, "customers", "delete", 2)]
            v.wh = SimpleNamespace(sql=lambda q, **kw: seen.append(q))
            said = []
            v.log = said.append
            source_changes.round_(v, 1)
            self.assertEqual(v.synth_round, 1)
            self.assertTrue(said and said[0].startswith("landing count skipped"))   # a record only: the round went on
            self.assertTrue(any(q.startswith(f"INSERT INTO {v.T}._synth_events") for q in seen))
            self.assertTrue(any(q.startswith(f"INSERT INTO {v.log_table} (target_table") for q in seen))
            m2 = json.load(open(os.path.join(w, "m1before-2.json")))
            self.assertEqual(m2["expect"], {"customers": {"create": 4, "delete": 2}})   # source 2's, by operation

    def test_a_synthetic_round_records_what_it_landed_for_its_silver_round(self):
        import json
        from types import SimpleNamespace

        from lfc_change_source import synth_sql
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, nsrc=2, engine="sqlserver", args=("--one-database", "--snap", "files", "--synth", "--nsrc", "2"))
            set_sources(v)
            v.synth = synth_sql.Spec({"customers": [{"name": "id", "type": "long", "primary_key": True}]},
                                     {"customers": 5}, [v.destp[1], v.destp[2]])
            v.tables = ["customers"]
            v.write = lambda name, text: open(os.path.join(w, name), "w").write(text)
            v.q = lambda q: [(0, "customers", "create", 4)]
            v.log = lambda m: None

            def hist(version, op, rows, size):
                r = [None] * 14
                r[0], r[4], r[13] = str(version), op, json.dumps({"numOutputRows": str(rows), "numOutputBytes": str(size)})
                return r
            history = [[hist(7, "CREATE TABLE", 0, 0)]]

            def sql(q, **kw):
                seen.append(q)
                if q.startswith("DESCRIBE HISTORY"):
                    rows = history[0][:1] if "LIMIT 1" in q else history[0]
                    return SimpleNamespace(collect=lambda rows=rows: rows)
                if q.startswith(f"INSERT INTO {v.log_table}"):
                    history[0] = [hist(8, "WRITE", 8, 640)] + history[0]
                return SimpleNamespace(collect=list)
            v.wh = SimpleNamespace(sql=sql)
            source_changes.round_(v, 1)
            self.assertEqual(v.landing[1]["rows"], 8)
            self.assertEqual(v.landing[1]["bytes"], 640)
            self.assertGreaterEqual(v.landing[1]["seconds"], 0)

    def test_a_shared_snapshot_s_runs_one_a_source_its_bytes_by_its_rows(self):
        from zerobus_debezium import control
        rows = control.intake_runs(
            [{"source": "*", "table": "`c`.`s_snap`.`orders`", "rows": 30, "seconds": 4.0, "bytes": 3000,
              "by": {"p1": 10, "p2": 20}},
             {"source": "p1", "table": "`c`.`s_snap1`.`items`", "rows": 5, "seconds": 1.0, "bytes": 500}],
            {"`c`.`s_snap`.`orders`": "orders", "`c`.`s_snap1`.`items`": "items"}, {"p1": "db1", "p2": "db2"}, "volume")
        self.assertEqual([(r["source"], r["tbl"], r["rows"], r["bytes"], r["seconds"]) for r in rows],
                         [("db1", "orders", 10, 1000, 4.0), ("db2", "orders", 20, 2000, 4.0),
                          ("db1", "items", 5, 500, 1.0)])
        self.assertEqual(rows[0]["snapshot_table"], "c.s_snap.orders")

    def test_a_shared_snapshot_table_from_the_snapshot_list(self):
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, nsrc=2)
            set_sources(v)
            with open(os.path.join(w, "_snapshot.tsv"), "w") as f:
                f.write("".join(f"customers\t{v.destp[i]}\ttable\t5\t`c`.`s_snap`.`customers`\n" for i in (1, 2)))
            for i in (1, 2):
                self.assertEqual(snapshot_tables.snapshots(v, i)["customers"]["snapshot_table"], "`c`.`s_snap`.`customers`")

    def test_postgres_sources_are_ordered_by_lsn_with_no_replay_window(self):
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, engine="postgres")
            set_sources(v)
            c = change_sources.sources(v, 1)["customers"]
            self.assertEqual((c.seq, c.replays_ns), ("lsn", 0))   # a replay keeps its event's LSN
            self.assertEqual(snapshot_tables.snapshots(v, 1)["customers"]["position"].kind, "lsn")

    def test_mysql_sources_are_ordered_by_binlog_with_binary_as_hex(self):
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, engine="mysql")
            set_sources(v)
            c = change_sources.sources(v, 1)["customers"]
            self.assertEqual((c.seq, c.replays_ns, c.binhex), ("binlog", 0, True))   # a replay keeps its position
            self.assertEqual(snapshot_tables.snapshots(v, 1)["customers"]["position"].kind, "binlog")
            self.assertFalse(change_sources.sources(fake_vm(w)[0], 1)["customers"].binhex)
            v.precision = {1: {("customers", "tier"): 3, ("notes", "tier"): 6}}   # a DATETIME(3): milliseconds
            self.assertEqual(change_sources.sources(v, 1)["customers"].precision, {"tier": 3})

    def test_sqlserver_datetime2_and_time_precision_through_the_connection(self):
        """The schema through the connection names no fraction digits: they're read from information_schema, so
        Debezium's nanoseconds (DATETIME2(7), TIME(7)) and milliseconds (DATETIME) decode right."""
        from types import SimpleNamespace
        from unittest import mock
        with tempfile.TemporaryDirectory() as w:
            seen = []

            def q(sql):
                seen.append(sql)
                return [("d1", "dbo", "orders", 1, "id", "BIGINT", 1, "", None),   # the catalog: digits in its rows
                        ("d1", "dbo", "orders", 2, "placed", "TIMESTAMP_NTZ", 0, "", 7),
                        ("d1", "dbo", "orders", 3, "at", "TIMESTAMP_NTZ", 0, "", 3)]
            v = SimpleNamespace(s=parse("--engine", "sqlserver", "--snap", "remote_query"), conn="c", precision={},
                                dbs=[SimpleNamespace(i=1, database="d1", schema="dbo")], q=q, use=lambda i: None,
                                wh=SimpleNamespace(sql=lambda s: SimpleNamespace(collect=lambda: q(s))),
                                version="2022", file=lambda f: os.path.join(w, f),
                                write=lambda f, t: open(os.path.join(w, f), "w").write(t),
                                read=lambda f: open(os.path.join(w, f)).read(),
                                py=lambda *a, **k: SimpleNamespace(stdout="tables: []\n", returncode=0, stderr=""))
            set_sources(v)
            with mock.patch.object(harness_run, "tsv_of", return_value=""):
                schema_document.fetch_schemas(v)
            tsv = open(os.path.join(w, "schema-1.tsv")).read().splitlines()
        self.assertEqual([x.split("\t")[-1] for x in tsv], ["", "7", "3"])   # the schema's too (the fan-in decodes by it)
        self.assertEqual(v.precision, {1: {("orders", "placed"): 7, ("orders", "at"): 3}})
        self.assertEqual(len(seen), 1)                                            # one query: columns and digits
        self.assertIn("IN ('datetime', 'datetime2', 'time') THEN c.scale END AS datetime_precision", seen[0])

    def test_the_sources_of_one_database_read_in_one_query(self):
        """--one-database: every source's schema and digits of fraction in one catalog query, however many sources
        (a query a source read the whole database's information_schema each time); each source gets its own rows."""
        from types import SimpleNamespace
        from unittest import mock
        with tempfile.TemporaryDirectory() as w:
            seen = []

            def q(sql):
                seen.append(sql)
                return [(d, x, "orders", 1, "id", "BIGINT", 1, "", None) for d, x in (("shop", "s1"), ("shop", "s2"))] + \
                       [("shop", "s1", "orders", 2, "placed", "TIMESTAMP_NTZ", 0, "", 7),
                        ("shop", "s2", "orders", 2, "placed", "TIMESTAMP_NTZ", 0, "", 3)]
            v = SimpleNamespace(s=parse("--engine", "sqlserver", "--snap", "remote_query"), conn="c", precision={},
                                dbs=[SimpleNamespace(i=i, database="shop", schema=f"s{i}") for i in (1, 2)], q=q,
                                use=lambda i: None, wh=SimpleNamespace(sql=lambda s: SimpleNamespace(collect=lambda: q(s))),
                                version="2022", file=lambda f: os.path.join(w, f),
                                write=lambda f, t: open(os.path.join(w, f), "w").write(t),
                                read=lambda f: open(os.path.join(w, f)).read(),
                                py=lambda *a, **k: SimpleNamespace(stdout="tables: []\n", returncode=0, stderr=""))
            set_sources(v)
            with mock.patch.object(harness_run, "tsv_of", return_value=""):
                schema_document.fetch_schemas(v)
            two = [open(os.path.join(w, f"schema-{i}.tsv")).read().splitlines() for i in (1, 2)]
        self.assertEqual(len(seen), 1)                     # one query for every source: not 2 a source
        self.assertIn("FROM [shop].sys.tables t", seen[0])  # the sys catalog (information_schema grew faster)
        self.assertIn("s.name IN (N''s1'', N''s2'')".replace("''", "'"), seen[0])
        self.assertEqual([[x.split("\t")[-1] for x in f] for f in two], [["", "7"], ["", "3"]])
        self.assertEqual(v.precision, {1: {("orders", "placed"): 7}, 2: {("orders", "placed"): 3}})

    def test_sqlserver_by_change_lsn_its_schema_query_and_its_audit_feed(self):
        e, seqx, replay = harness_run.ordering("sqlserver")
        self.assertEqual((e.seq, replay), ("change_lsn", 0))   # a replay keeps its change's LSN
        self.assertIn("COALESCE(value:source:change_lsn::STRING, value:source:commit_lsn::STRING)", seqx)   # a snapshot row: commit_lsn
        q = FETCH.format(conn="c", db="d", schema="dbo", hidden=HIDDEN["sqlserver"], dtype=DTYPE["sqlserver"])
        self.assertIn("WHEN 'int' THEN 'integer' WHEN 'decimal' THEN 'numeric'", q)   # as FETCH's CASE names them
        self.assertIn("c.table_name <> 'systranschemas'", q)
        self.assertNotIn("is_hidden", q)
        from types import SimpleNamespace
        got, wrote = [], {}
        v = SimpleNamespace(s=parse("--engine", "sqlserver"), dbs=[SimpleNamespace(i=1, database="d1", schema="dbo")],
                            r=SimpleNamespace(sql=lambda q, d, sch: got.append((q, d, sch)) or "x\n"),
                            use=lambda i: self.fail("feeds runs on a thread: no v.use"), write=wrote.__setitem__)
        set_sources(v)
        run_claims.feeds(v)
        self.assertIn("FROM dbo.audit ORDER BY seq", got[0][0])
        self.assertIn("NVARCHAR(4000)", got[0][0])   # sqlcmd shows 256 characters of a MAX value
        self.assertEqual((got[0][1:], wrote), (("d1", "dbo"), {"feed-1.tsv": "x\n"}))

    def test_oracle_sources_are_ordered_by_scn_and_redo_record_as_text(self):
        from lfc_change_source.contract import Position
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, engine="oracle")
            set_sources(v)
            v.dbs[0].t_ns = 2731465
            c = change_sources.sources(v, 1)["customers"]
            self.assertEqual((c.seq, c.replays_ns, c.destination), ("scn_rs", 0, "oracle1.SHOP1.customers"))
            self.assertEqual(snapshot_tables.snapshots(v, 1)["notes"]["position"], Position("scn_rs", "00000000000002731465"))
            asked = []
            v.q = lambda q: asked.append(q) or []   # no event yet: T, in the kind's text form
            self.assertEqual(change_sources.uptos(v)[1].value, "00000000000002731465")
            v.q = lambda q: asked.append(q) or [["oracle1.SHOP1", "00000000000002731999"]]   # its newest event
            self.assertEqual(change_sources.uptos(v)[1].value, "00000000000002731999")
            self.assertEqual(len(asked), 2)   # one statement a round, however many sources
            self.assertIn("substring_index(destination, '.', 2)", asked[0])
            self.assertEqual(harness_run.lit(v, "00000000000002731465"), "'00000000000002731465'")

    def test_an_observed_round_has_views_of_what_it_made(self):
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, nsrc=2)
            set_sources(v)
            v.observed, v.left_out = {"customers", "notes"}, {"notes"}   # --observe: no history, no keyless notes
            silver_build.union_views(v)
            self.assertEqual([q.split(" COMMENT ")[0].rsplit(".", 1)[1] for q in seen], ["`customers`"])
            v.observed, v.left_out = {"notes"}, {"notes"}   # customers' schema pinned, notes' still observes
            silver_build.union_views(v)
            self.assertEqual([q.split(" COMMENT ")[0].rsplit(".", 1)[1] for q in seen[1:]],
                             ["`customers`", "`customers__history`"])
            v.observed, v.left_out = set(), set()      # pinned: every view, made again
            silver_build.union_views(v)
            self.assertEqual(len(seen), 6)

    def test_views_with_source_made_once_for_the_same_columns(self):
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, nsrc=2)
            set_sources(v)
            silver_build.union_views(v)
            hist = next(q for q in seen if "`customers__history`" in q.split(" AS ")[0])
            self.assertIn("__START_AT, __END_AT, 'crdb2.public' AS _source FROM "
                          "`c`.`rlee_crdb_shop_dbz_1764400000_silver2`.`customers__history`", hist)
            self.assertEqual(len(seen), 3)   # customers, its history, notes (keyless: no history)
            silver_build.union_views(v)
            self.assertEqual(len(seen), 3)
            with open(v.file("schema.yaml")) as f:   # round 5: a column retyped (wider): the views made again
                retyped = f.read().replace("{name: tier, type: string}", "{name: tier, type: long}")
            with open(v.file("schema.yaml"), "w") as f:
                f.write(retyped)
            silver_build.union_views(v)
            self.assertEqual(len(seen), 6)


class Shards(unittest.TestCase):
    def test_the_shells_rule_each_shard_with_a_table(self):
        from canonical_sql import shard_of
        from zerobus_debezium import layout
        tables = ["customers", "orders", "visits", "notes", "items"]
        got = layout.split(tables, 3)
        self.assertEqual(sorted(t for ts in got.values() for t in ts), sorted(tables))
        self.assertTrue(all(ts and all(shard_of(t, 3) == k for t in ts) for k, ts in got.items()))
        self.assertEqual(layout.split(tables, 1), {0: tables})
        self.assertEqual(list(layout.split(["customers"], 4)), [shard_of("customers", 4)])   # no empty shard

    def test_silver_split_reads_each_table_from_its_shards_schema(self):
        from canonical_sql import shard_of
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, nsrc=2, args=("--pipes", "2", "--split", "--nsrc", "2"))
            set_sources(v)
            k = {t: shard_of(t, 2) for t in ("customers", "notes")}
            self.assertEqual(harness_run.silver_of(v, 2, "customers"),
                             f"`c`.`rlee_crdb_shop_dbz_1764400000_silver2_s{k['customers']}`")
            silver_build.union_views(v)
            notes = next(q for q in seen if "VIEW `c`.rlee_crdb_shop_dbz_1764400000.`notes`" in q)
            self.assertIn(f"FROM `c`.`rlee_crdb_shop_dbz_1764400000_silver1_s{k['notes']}`.`notes`", notes)
            self.assertEqual(sorted(harness_run.silver_schemas(v)), sorted(f"rlee_crdb_shop_dbz_1764400000_silver{i}_s{x}"
                                                                 for i in (1, 2) for x in set(k.values())))
            ran = harness_run.shards(v, lambda shard, names: (shard, names))   # each shard its tables, in shard order
            self.assertEqual(ran, sorted((x, [t for t in k if k[t] == x]) for x in set(k.values())))
        v.tables = []   # --cleanup: the tables aren't known, so every shard PIPES allows
        self.assertEqual(len(harness_run.silver_schemas(v)), 4)   # 2 sources x 2

    def test_one_silver_schema_a_source_without_split(self):
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w)
            set_sources(v)
            self.assertEqual(harness_run.silver_of(v, 1, "notes"), "`c`.`rlee_crdb_shop_dbz_1764400000_silver1`")
            self.assertEqual(harness_run.silver_schemas(v), ["rlee_crdb_shop_dbz_1764400000_silver1"])


class Pipeline(unittest.TestCase):
    def test_every_table_auto_cdc_with_history(self):
        with tempfile.TemporaryDirectory() as w:
            v, _ = fake_vm(w, args=("--silver", "pipeline"))
            set_sources(v)
            p = routing_policy.policy(v, {"customers": None, "notes": None})
            self.assertEqual((p.silver_chosen, p.history), ({"customers": "auto_cdc", "notes": "auto_cdc"}, "all"))
            v, _ = fake_vm(w)
            set_sources(v)
            self.assertEqual(routing_policy.policy(v, {"customers": None}).silver_chosen, {})   # merge: the plan's cell

    def test_lists_written_pipeline_made_once_and_changed_entries_refreshed(self):
        from types import SimpleNamespace
        from zerobus_debezium import names, silver_pipeline
        calls = []
        old = (silver_pipeline.jobs.upload_file, silver_pipeline.pipeline.create)
        silver_pipeline.jobs.upload_file = lambda api, path, data: calls.append(("upload", path, data))
        silver_pipeline.pipeline.create = lambda api, spec: calls.append(("create", spec)) or "P1"
        v = SimpleNamespace(s=parse("--silver", "pipeline"), n=names.of("rlee", "cockroachdb", "shop", 1764400000),
                            me="me@example.com", api=SimpleNamespace(host="https://h"), pipes={}, pipe_lists={},
                            pipe_deployed=True, log_table="`c`.s.cdc_log", link=lambda *a: None)
        set_sources(v)
        item = {"target": "customers", "history": "customers_history", "exprs": ["a"], "logs": ["`c`.s.cdc_log"]}
        try:
            got = silver_pipeline.keep(v, (1, None), "s_silver1", [[item, {"target": "notes", "exprs": ["t"]}]], [])
            self.assertEqual(got, ("P1", []))   # a first update builds every table
            spec = calls[1][1]
            self.assertEqual((spec["name"], spec["schema"], spec["serverless"], spec["continuous"]),
                             (v.n.silver_pipeline(1), "s_silver1", True, False))
            self.assertEqual(spec["configuration"]["cdc.tables"],
                             "/Workspace/Users/me@example.com/crdb_dbz_1764400000/silver/tables-1.json")
            moved = {**item, "logs": ["`c`.s.cdc_log_customers"]}   # its own log after a move
            got = silver_pipeline.keep(v, (1, None), "s_silver1", [[moved, {"target": "notes", "exprs": ["t"]}]],
                                       ["notes"])
            self.assertEqual(got, ("P1", ["customers", "customers_history", "notes"]))
            self.assertEqual(sum(c[0] == "create" for c in calls), 1)
        finally:
            silver_pipeline.jobs.upload_file, silver_pipeline.pipeline.create = old

    def test_history_views_give_the_position_and_a_refresh_updates_the_rest(self):   # review
        from types import SimpleNamespace
        from zerobus_debezium import silver_pipeline
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, args=("--silver", "pipeline"))
            set_sources(v)
            silver_build.union_views(v)
            hist = next(q for q in seen if "`customers__history`" in q.split(" AS ")[0])
            self.assertIn("__START_AT.v AS __START_AT, __END_AT.v AS __END_AT", hist)
        bodies = []
        old = silver_pipeline.pipeline.start_update, silver_pipeline.pipeline.get_update
        silver_pipeline.pipeline.start_update = lambda api, pid, refresh=None, **b: bodies.append((refresh, b)) or "u"
        silver_pipeline.pipeline.get_update = lambda api, pid, u: {"state": "COMPLETED"}
        triggered = SimpleNamespace(silver_continuous=False)
        v = SimpleNamespace(api=None, s=triggered, pipe_lists={(1, None): [[{"target": "a", "history": "a_history"},
                                                                            {"target": "b", "history": "b_history"}]]})
        set_sources(v)
        try:
            self.assertEqual(silver_pipeline.run(v, {(1, None): ("P", ["a", "a_history"])}, 60), ("COMPLETED", ""))
        finally:
            silver_pipeline.pipeline.start_update, silver_pipeline.pipeline.get_update = old
        self.assertEqual(bodies, [(["a", "a_history"], {"refresh_selection": ["b", "b_history"]})])
        upper = SimpleNamespace(api=None, s=triggered, pipe_lists={(1, None): [[{"target": "TELLER",
                                                                                 "history": "TELLER_history"},
                                                                                {"target": "BRANCH"}]]})
        set_sources(upper)
        bodies.clear()
        silver_pipeline.pipeline.start_update = lambda api, pid, refresh=None, **b: bodies.append((refresh, b)) or "u"
        silver_pipeline.pipeline.get_update = lambda api, pid, u: {"state": "COMPLETED"}
        try:   # Db2's and Oracle's upper-case tables: the pipeline keeps their names in lower case
            silver_pipeline.run(upper, {(1, None): ("P", ["TELLER", "TELLER_history"])}, 60)
        finally:
            silver_pipeline.pipeline.start_update, silver_pipeline.pipeline.get_update = old
        self.assertEqual(bodies, [(["teller", "teller_history"], {"refresh_selection": ["branch"]})])

    def test_continuous_waits_for_every_change_flow_to_catch_up(self):   # --silver-continuous
        from types import SimpleNamespace
        from unittest import mock

        from zerobus_debezium import silver_pipeline as sp
        lists = {(0, None): [[{"target": "t", "history": "t__history"}, {"target": "u"}]]}
        v = SimpleNamespace(api=None, wh=None, log_table="c.s.cdc_log", s=SimpleNamespace(silver_continuous=True),
                            pipe_lists=lists, pipe_changed={(0, None): False})
        set_sources(v)

        def ev(flow, caught, failed=None):   # pipeline.flows_caught_up's rows
            return SimpleNamespace(flow=flow, caught="2026-12-22 00:00:00" if caught else None, failed=failed)
        polls = iter([[ev("t_changes", True), ev("t__history_changes", False)],
                      [ev("t__history_changes", True), ev("u_changes", True), ev("u_snapshot", False)]])
        with mock.patch.object(sp.pipeline, "newest_update", return_value="u1"), \
                mock.patch.object(sp.pipeline, "get_update", return_value={"state": "RUNNING"}), \
                mock.patch.object(sp.pipeline, "start_update") as start, \
                mock.patch.object(sp.pipeline, "flows_caught_up", side_effect=lambda *a: next(polls)), \
                mock.patch.object(sp.lfc_bronze, "latest_commit", return_value=SimpleNamespace(value="t0")), \
                mock.patch.object(sp.time, "sleep"):
            self.assertEqual(sp.run(v, {(0, None): ("P", [])}, 600), ("COMPLETED", ""))
            start.assert_not_called()   # running, its lists the same: left running
        self.assertEqual(sp.flows(v, (0, None)), {"t_changes", "t__history_changes", "u_changes"})
        v.pipe_changed = {(0, None): True}   # a list changed: stopped and started again
        with mock.patch.object(sp.pipeline, "newest_update", return_value="u1"), \
                mock.patch.object(sp.pipeline, "get_update", side_effect=[{"state": "RUNNING"}, {"state": "CANCELED"},
                                                                          {"state": "FAILED"}]), \
                mock.patch.object(sp.pipeline, "stop") as stop, \
                mock.patch.object(sp.pipeline, "start_update", return_value="u2") as start, \
                mock.patch.object(sp.pipeline, "update_errors", return_value=["boom"]), \
                mock.patch.object(sp.lfc_bronze, "latest_commit", return_value=SimpleNamespace(value="t0")), \
                mock.patch.object(sp.time, "sleep"):
            self.assertEqual(sp.run(v, {(0, None): ("P", [])}, 600), ("FAILED", "boom"))
            stop.assert_called_once()
            start.assert_called_once()
        # a table with a snapshot: its snapshot flow caught up too, counted from the update's start (not the round's)
        v.pipe_lists = {(0, None): [[{"target": "s", "snapshot": {"table": "c.s.snap"}}]]}
        v.pipe_changed = {(0, None): False}
        self.assertEqual(sp.snapshot_flows(v, (0, None)), {"s_snapshot"})
        polls = iter([[ev("s_changes", True)], [ev("s_changes", True), ev("s_snapshot", False)],
                      [ev("s_snapshot", True)]])
        calls = []
        with mock.patch.object(sp.pipeline, "newest_update", return_value="u1"), \
                mock.patch.object(sp.pipeline, "get_update",
                                  return_value={"state": "RUNNING", "creation_time": 1766361600000}), \
                mock.patch.object(sp.pipeline, "flows_caught_up",
                                  side_effect=lambda *a: calls.append(a[2]) or next(polls)), \
                mock.patch.object(sp.lfc_bronze, "latest_commit", return_value=SimpleNamespace(value="t0")), \
                mock.patch.object(sp.time, "sleep"):
            self.assertEqual(sp.run(v, {(0, None): ("P", [])}, 600), ("COMPLETED", ""))
        self.assertEqual(calls, ["t0", "2025-12-22T00:00:00.000Z", "2025-12-22T00:00:00.000Z"])
        self.assertIn("SILVER_CONTINUOUS", settings.check(parse("--engine", "sqlserver", "--silver", "merge",
                                                                "--silver-continuous")))
        self.assertIn("LOG_PARTITION", settings.check(parse("--engine", "sqlserver", "--log-partition", "key")))
        self.assertEqual(settings.check(parse("--engine", "sqlserver", "--log-partition", "table")), "")
        w = SimpleNamespace(log_table="`c`.`s`.`cdc_log`", s=SimpleNamespace(catalog="c", silver_continuous=True,
                                                                            log_partition="table"))
        set_sources(w)
        with mock.patch.object(sp, "folder", return_value="/f"):   # the pipeline is told its log's partition column
            self.assertEqual(sp.spec(w, "p", "s", "/x")["configuration"]["cdc.log_partition"], "table_name")
            w.s.log_partition = ""
            self.assertNotIn("cdc.log_partition", sp.spec(w, "p", "s", "/x")["configuration"])

    def test_an_updates_error_names_its_exception(self):   # the update's event says FAILED, its exception why
        from types import SimpleNamespace
        from zerobus_debezium import silver_pipeline
        ev = [{"message": "Update 1 is FAILED.", "origin": {"update_id": "u1"},
               "error": {"exceptions": [{"message": "[INVALID_REFRESH_SELECTION.TABLE_NOT_FOUND] TELLER"}]}},
              {"message": "another update's", "origin": {"update_id": "u0"}}]
        v = SimpleNamespace(api=SimpleNamespace(pages=lambda *a, **k: iter(ev)))
        self.assertEqual(silver_pipeline.errors(v, "P", "u1"),
                         "Update 1 is FAILED. [INVALID_REFRESH_SELECTION.TABLE_NOT_FOUND] TELLER")

    def test_no_checkpoint_of_auto_cdc_tables(self):
        from types import SimpleNamespace
        seen = []
        v = SimpleNamespace(s=parse("--silver", "pipeline"), observe=lambda n, t: seen.append(n))
        set_sources(v)
        round_steps.checkpoint(v)
        self.assertEqual(seen, ["checkpoint-5"])


class Composite(unittest.TestCase):
    PLACE = os.path.join(HERE, "..", "placements", "shop-busy-quiet.yaml")

    def test_each_groups_producer_bronze_and_silver(self):
        from zerobus_debezium import layout
        s = parse("--placement", self.PLACE)
        self.assertEqual((s.silver, s.move), ("composite", False))
        self.assertEqual(vm.refuse(s), "")
        self.assertEqual(layout.servers(s, ["customers", "orders"]), {0: ["customers"], 1: ["orders"]})
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, args=("--placement", self.PLACE))
            set_sources(v)
            v.s = s
            self.assertEqual(routing_policy.policy(v, {"customers": None, "notes": None}).silver_chosen,
                             {"customers": "auto_cdc", "notes": "merge_round"})
            harness_run.own_logs(v)   # customers' own bronze, made once
            harness_run.own_logs(v)
            self.assertEqual(v.moved, {"customers": f"{v.T}.cdc_log_customers"})
            self.assertEqual(len(seen), 1)
            self.assertIn("CREATE TABLE `c`.rlee_crdb_shop_dbz_1764400000.cdc_log_customers AS SELECT", seen[0])

    def test_engines_with_a_server_each(self):   # several Debezium Servers a source: COMPOSITE_ENGINES
        mysql = parse("--engine", "mysql", "--snap", "remote_query", "--placement", self.PLACE)
        self.assertEqual(vm.refuse(mysql), "")
        self.assertIn("--placement on cockroachdb, mysql only",
                      vm.refuse(parse("--engine", "postgres", "--snap", "remote_query", "--placement", self.PLACE)))
        self.assertTrue(vm.refuse(parse("--engine", "sqlserver", "--snap", "remote_query", "--placement", self.PLACE)))

    def test_mysql_servers_have_their_own_server_id(self):   # a binlog client each
        from types import SimpleNamespace
        v = SimpleNamespace(s=parse("--engine", "mysql", "--snap", "remote_query", "--placement", self.PLACE),
                            e=engines.get("mysql"), tables=["customers", "orders"],
                            r=SimpleNamespace(conn=lambda db: {"database": db.database}, box=SimpleNamespace(alias="m")))
        set_sources(v)
        db = SimpleNamespace(i=1, database="shop1", schema="shop1")
        ids = {pk: producers.source_props(v, db, ["customers"], pk)[1]["debezium.source.database.server.id"]
               for pk in ("", "-s0", "-s1")}
        self.assertEqual(ids, {"": "5401", "-s0": "5401", "-s1": "5501"})


class Cleanup(unittest.TestCase):
    def test_cleanup_epoch_finds_the_runs_names(self):
        from types import SimpleNamespace
        from zerobus_debezium import destination, names
        n = names.of("rlee", "cockroachdb", "shop", 1764400000)
        cmds = []
        v = SimpleNamespace(n=n, P="podman", s=parse("--engine", "cockroachdb"), api=None,
                            go=lambda c, i=None: cmds.append(c) or "rlee-debezium-1764400000\n")
        set_sources(v)
        old = destination.find_principal
        destination.find_principal = lambda api, name: f"id-of-{name}"
        try:
            run_cleanup.leftovers(v)
        finally:
            destination.find_principal = old
        self.assertIn("^rlee-debezium[0-9]*-1764400000(-s[0-9]+)?$", cmds[0])
        self.assertEqual((v.producers, v.sp_id, v.conn, v.snap_schemas),
                         (["rlee-debezium-1764400000"], f"id-of-{n.principal}", n.connection,
                          ["rlee_crdb_shop_dbz_1764400000_snap1"]))

    def test_cleanup_epoch_finds_the_runs_dashboards(self):
        from types import SimpleNamespace
        from unittest import mock
        from zerobus_debezium import names
        n = names.of("rlee", "cockroachdb", "shop", 1764400000)
        v = SimpleNamespace(n=n, P="podman", s=parse("--engine", "cockroachdb"), api=None, me="me",   # no --dashboard
                            go=lambda c, i=None: "", tables=None)
        set_sources(v)
        mine = harness_run.silver_schemas(v)[0]
        with mock.patch.object(destination, "find_principal", return_value=None), \
                mock.patch.object(dashboard, "deployed", return_value={mine: "d1", "someone_elses": "d2"}):
            run_cleanup.leftovers(v)
        self.assertEqual(v.dashboards, {mine: "d1"})


    def test_cleanup_removes_the_client_container_too(self):   # Informix's and Db2's sq.py, on the run's network
        from types import SimpleNamespace
        from zerobus_debezium import names
        n = names.of("rlee", "informix", "tpch", 1764400000)
        cmds = []
        v = SimpleNamespace(n=n, P="podman", s=parse("--engine", "informix"), producers=["p1"], rd="/h", sp_id=None,
                            exported=False, conn=None, snap_schemas=[], api=None, log=lambda m: None,
                            go=lambda c, i=None: cmds.append(c) or "0")
        set_sources(v)
        old = uc.delete_schema
        uc.delete_schema = lambda api, name: None
        try:
            run_cleanup.cleanup(v)
        finally:
            uc.delete_schema = old
        self.assertIn(f"rm -f --ignore p1 {n.source} {n.secondary} {n.client} ", cmds[0])
        self.assertIn(f"network rm {n.network}", cmds[0])
        self.assertIn(n.client, cmds[1])
        self.assertIn("rm -rf -- /h 2>/dev/null || sudo -n rm -rf -- /h", cmds[0])   # a producer's data/ isn't ours

    def test_cleanup_trashes_the_runs_dashboards(self):
        from types import SimpleNamespace
        from lfc_rest import Rest
        from zerobus_debezium import names
        gone = []
        api = Rest(lambda m, p, q, b: gone.append((m, p)) or {})
        v = SimpleNamespace(n=names.of("rlee", "postgres", "shop", 1764400000), P="podman", s=parse("--engine", "postgres"),
                            producers=[], rd="/h", sp_id=None, exported=False, conn=None, snap_schemas=[], api=api,
                            log=lambda m: None, go=lambda c, i=None: "0",
                            dashboards={"s1": "https://ws/dashboardsv3/d1/published?o=1"})
        set_sources(v)
        old = uc.delete_schema
        uc.delete_schema = lambda api, name: None
        try:
            run_cleanup.cleanup(v)
        finally:
            uc.delete_schema = old
        self.assertIn(("DELETE", "/api/2.0/lakeview/dashboards/d1"), gone)

class FeedMoved(unittest.TestCase):
    def test_copies_what_it_lacks_up_to_the_rounds_position(self):   # review: no event lost to a late landing
        from lfc_change_source.contract import Position
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w)
            set_sources(v)
            v.moved["customers"] = "`c`.s.cdc_log_customers"
            v.last_to = {1: Position("ts_ns", "1764400000500")}   # a checkpoint's trim at or before it stays
            silver_build.feed_moved(v, {1: Position("ts_ns", "1764400000999")})
            q = seen[0]
            self.assertIn("l.value:ts_ns::BIGINT > 1764400000500", q)
            self.assertIn("LEFT ANTI JOIN `c`.s.cdc_log_customers o", q)
            self.assertIn("l.value:ts_ns::BIGINT <= 1764400000999", q)
            self.assertIn(f"- {harness_run.REPLAY_NS}", q)

    def test_postgres_copies_by_lsn(self):
        from lfc_change_source.contract import Position
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, engine="postgres")
            set_sources(v)
            v.moved["customers"] = "`c`.s.cdc_log_customers"
            v.last_to = {}
            silver_build.feed_moved(v, {1: Position("lsn", "29736864")})
            q = seen[0]
            self.assertIn("o.value:source:lsn::BIGINT = l.value:source:lsn::BIGINT", q)
            self.assertIn("l.value:source:lsn::BIGINT <= 29736864", q)
            self.assertIn("coalesce(max(value:source:lsn::BIGINT), 0)", q)
            self.assertNotIn("ts_ns", q)


class FeedMovedText(unittest.TestCase):
    def test_oracle_compares_positions_as_text_with_no_replay_window(self):
        from lfc_change_source.contract import Position
        with tempfile.TemporaryDirectory() as w:
            v, seen = fake_vm(w, engine="oracle")
            set_sources(v)
            v.moved["customers"] = "`c`.s.cdc_log_customers"
            v.last_to = {1: Position("scn_rs", "00000000000002731465")}
            silver_build.feed_moved(v, {1: Position("scn_rs", "000000000000027314990x00000a.000123.0010")})
            q = seen[0]
            self.assertIn("<= '000000000000027314990x00000a.000123.0010'", q)
            self.assertIn("> '00000000000002731465'", q)
            self.assertNotIn("max(", q)   # no bound by the moved table's newest: a late event still comes (review)
            self.assertNotIn(" - 0", q)


class Feeds(unittest.TestCase):
    def test_postgres_reads_each_audit_table_without_changing_the_current_source(self):   # it runs on a thread
        from types import SimpleNamespace
        got, wrote = [], {}
        v = SimpleNamespace(s=parse("--engine", "postgres"), use=lambda i: self.fail("v.use from a thread"),
                            dbs=[SimpleNamespace(i=i, database=f"d{i}", schema=f"d{i}") for i in (1, 2)],
                            r=SimpleNamespace(sql=lambda q, db, sch: got.append((db, sch, q)) or "h\n"),
                            write=lambda n, t: wrote.update({n: t}))
        set_sources(v)
        run_claims.feeds(v)
        self.assertEqual([(d, s) for d, s, _ in got], [("d1", "d1"), ("d2", "d2")])
        self.assertIn("FROM d2.audit ORDER BY seq", got[1][2])
        self.assertEqual(sorted(wrote), ["feed-1.tsv", "feed-2.tsv"])

    def test_oracle_reads_each_lfc_audit_as_json_text(self):
        from types import SimpleNamespace
        got = []
        v = SimpleNamespace(s=parse("--engine", "oracle"), use=lambda i: self.fail("v.use from a thread"),
                            dbs=[SimpleNamespace(i=1, database="shop1", schema="SHOP1")],
                            r=SimpleNamespace(sql=lambda q, db, sch: got.append((db, sch, q)) or "h\n"),
                            write=lambda n, t: None)
        set_sources(v)
        run_claims.feeds(v)
        self.assertEqual(got[0][:2], ("shop1", "SHOP1"))
        self.assertIn("""'{"after":' || NVL(row_data, 'null') || ',"updated":"' || seq || '"}' FROM lfc_audit""",
                      got[0][2])
        self.assertTrue(got[0][2].endswith("ORDER BY seq;\n"))   # SQL*Plus: a statement a line (sq.sh adds EXIT)


class MySql(unittest.TestCase):
    def test_reads_its_audit_table_as_json_text(self):
        from types import SimpleNamespace
        got, wrote = [], {}
        client = "podman exec -i c sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD exec mysql -uroot -B --x=y d1'"
        v = SimpleNamespace(s=parse("--engine", "mysql"), use=lambda i: self.fail("v.use from a thread"),
                            dbs=[SimpleNamespace(i=1, database="d1", schema="d1")],
                            r=SimpleNamespace(client=lambda db: client if db == "d1" else "?",
                                              vm=lambda c, q: got.append((c, q)) or "h\n"),
                            write=lambda n, t: wrote.update({n: t}))
        set_sources(v)
        run_claims.feeds(v)
        self.assertIn("mysql -uroot -B -r --x=y d1", got[0][0])   # raw: -B alone doubles JSON's backslashes
        self.assertIn("CONCAT('{\"after\":', COALESCE(row_data, 'null')", got[0][1])
        self.assertIn("FROM audit ORDER BY seq", got[0][1])
        self.assertEqual(list(wrote), ["feed-1.tsv"])

    def test_audit_triggers_made_again_from_the_columns_now(self):
        from types import SimpleNamespace
        sent, obs = [], []
        cols = "column_name\tdata_type\nid\tint\ntier\tvarchar\npaid\tboolean\n"
        v = SimpleNamespace(s=parse("--engine", "mysql"), db=SimpleNamespace(schema="shop1"),
                            src=lambda q: sent.append(q) or (cols if len(sent) == 1 else ""),
                            observe=lambda n, t: obs.append(n))
        set_sources(v)
        source_changes.audit_redo(v, "customers")
        self.assertIn("table_schema = 'shop1' AND table_name = 'customers'", sent[0])
        self.assertIn("DROP TRIGGER IF EXISTS `customers_ai`;", sent[1])
        self.assertIn("'tier', NEW.`tier`", sent[1])
        self.assertIn("IF(NEW.`paid` IS NULL", sent[1])   # a boolean as JSON true/false
        self.assertNotIn("CREATE TABLE audit", sent[1])
        self.assertEqual(obs, [])
        source_changes.audit_redo(SimpleNamespace(s=parse("--engine", "postgres")), "customers")   # MySQL's only

    def test_oracle_dates_come_as_milliseconds(self):   # Debezium's Timestamp: a DATE as epoch ms, not micro
        import subprocess
        q = ORACLE_FETCH.format(conn="c", pdb="P", schema="TPCH1")
        self.assertIn("CASE WHEN data_type = 'DATE' THEN 3 WHEN data_type LIKE 'TIMESTAMP%' THEN CAST(data_scale AS INT)", q)
        with tempfile.TemporaryDirectory() as w:
            f = os.path.join(w, "s.tsv")
            open(f, "w").write("ORDERS\t1\tO_ORDERKEY\tBIGINT\t1\t\t\nORDERS\t2\tO_ORDERDATE\tTIMESTAMP_NTZ\t0\t\t3\n")
            y = subprocess.run([sys.executable, "-I", os.path.join(HERE, "..", "scripts", "schema-tsv-to-canonical.py"), f, "t"],
                               capture_output=True, text=True, check=True).stdout
        self.assertIn("name: O_ORDERDATE\n        type: timestamp\n        precision: 3", y)   # the fan-in decodes by it
        self.assertNotIn("name: O_ORDERKEY\n        type: long\n        precision", y)

    def test_history_check_reads_a_dates_midnight_in_a_timestamp_column(self):   # Oracle's DATE at T, from the model
        import json
        import subprocess
        with tempfile.TemporaryDirectory() as w:
            f = {n: os.path.join(w, n) for n in ("schema", "snap", "feed", "hist")}
            open(f["schema"], "w").write("ORDERS\t1\tK\tBIGINT\t1\t\t\nORDERS\t2\tD\tTIMESTAMP_NTZ\t0\t\t3\n")
            open(f["snap"], "w").write("K\tD\n1\t1992-01-01\n")
            ev = json.dumps({"after": {"K": 1, "D": "1992-01-02 00:00:00"}, "updated": "5"}).encode().hex()
            open(f["feed"], "w").write(f"ORDERS\t\t\\x{ev}\n")
            open(f["hist"], "w").write("1\t1992-01-01 00:00:00.000000\n1\t1992-01-02 00:00:00.000000\n")
            p = subprocess.run([sys.executable, "-I", os.path.join(HERE, "..", "scripts", "scd2-history-check.py"),
                                f["schema"], "ORDERS", f["snap"], f["feed"], f["hist"]], capture_output=True, text=True)
        self.assertEqual((p.returncode, p.stdout.strip()), (0, "2 2 0:"))

    def test_schema_query_and_names_in_mysql_quoting(self):
        q = FETCH_MYSQL.format(conn="c", db="shop1", schema="shop1")
        self.assertIn("database => 'shop1'", q)
        self.assertIn("IF(column_key = 'PRI', 1, 0)", q)
        self.assertIn("IF(data_type = 'datetime', datetime_precision, NULL)", q)   # MySQL names every primary key PRIMARY: no join on it
        self.assertIn("table_schema = 'shop1'", q)
        from types import SimpleNamespace
        seen = []
        v = SimpleNamespace(s=parse("--engine", "mysql"), model_tables=[{"name": "orders"}], tables=["orders"],
                            db=None, src_on=lambda db, q, srcq=False: seen.append(q) or "tbl\tn\norders\t5\n")
        set_sources(v)
        self.assertEqual(harness_run.counts(v), [("orders", 5)])
        self.assertIn("FROM `orders`;", seen[0])


class GoldInTheBackground(unittest.TestCase):
    def test_checked_after_its_refresh_against_the_source_read_before(self):   # the refresh overlaps the next round
        from concurrent.futures import Future
        from types import SimpleNamespace
        claims, seen = [], []
        f = Future()
        v = SimpleNamespace(gold="g", gold_q="SELECT 1", T="`c`.s", s=SimpleNamespace(nsrc=1, engine="cockroachdb"),
                            dbs=[SimpleNamespace(i=1)], destp={1: "crdb1.public"}, src_on=lambda db, q, srcq: "h\nb\na",
                            qtsv=lambda q: seen.append(q) or "a\nb", claim=lambda n, ok, t: claims.append((n, ok)),
                            observe=lambda n, t: claims.append((n, t)), pending={"future": f, "silver_s": 9})
        set_sources(v)
        run_claims.gold(v, 2)
        self.assertEqual((claims, seen), ([], []))   # nothing read of the MV while it refreshes
        f.set_result(54.0)
        run_claims.settle(v)
        self.assertEqual(claims[0], ("gold-2", True))
        self.assertIn("gold refresh 54s", claims[1][1])
        self.assertIsNone(v.pending)
        v.pending = None
        run_claims.gold(v, 3)   # no refresh running (silver failed): checked at once
        self.assertEqual(claims[-1], ("gold-3", True))


OBJ = ("--engine", "cockroachdb", "--silver", "merge", "--snap", "object_store", "--snap-store-file", "/home/u/snap.uri",
       "--snap-location", "abfss://c@acct.dfs.core.windows.net/lfc")


class ObjectStore(unittest.TestCase):
    def test_settings_refuse_a_credential_on_the_command_line_or_half_set(self):
        self.assertEqual(vm.refuse(parse(*OBJ)), "")
        for bad in (("--snap-store-file", "azure-blob://c/p?AZURE_ACCOUNT_KEY=k"), ("--snap-store-file", "snap.uri"),
                    ("--snap-store-file", "/h/a b"), ("--snap-location", "/Volumes/c/s/v"),
                    ("--snap-location", "abfss://c@a.dfs.core.windows.net?s"),
                    ("--snap-location", "abfss://c@a.dfs.core.windows.net/a'b"), ("--snap-location", "s3://b/a b"),
                    ("--snap-location", "s3://b/caf\u00e9")):
            args = list(OBJ)
            args[args.index(bad[0]) + 1] = bad[1]
            self.assertIn("SNAP=object_store", settings.check(parse(*args)), bad)
        self.assertIn("with SNAP=object_store", settings.check(parse("--snap-store-file", "/h/f")))
        self.assertIn("SNAP=parquet: vm takes", settings.check(parse("--snap", "parquet")))
        self.assertIn("no export to object storage", settings.check(parse(*OBJ[2:], "--engine", "postgres")))

    def test_remote_query_is_cockroachdb_and_postgres_only_and_exports_nothing(self):
        from types import SimpleNamespace
        rq = ("--engine", "cockroachdb", "--silver", "merge", "--snap", "remote_query")
        self.assertEqual(settings.check(parse(*rq)), "")
        self.assertEqual(settings.check(parse(*rq[2:], "--engine", "postgres")), "")
        self.assertIn("no Unity Catalog connection type", settings.check(parse(*rq[4:], "--engine", "db2")))
        self.assertEqual(settings.check(parse(*rq[2:], "--engine", "sqlserver")), "")
        v = SimpleNamespace(s=parse(*rq), src=lambda q: self.fail("no export"), go=lambda c: self.fail("no copy"))
        set_sources(v)
        snapshot_export.export_snapshot(v)   # read later through the connection
        self.assertEqual(v.snap_s, 0)

    def test_snapshot_intake_source_specs(self):
        import runpy
        si = runpy.run_path(os.path.join(os.path.dirname(__file__), "..", "scripts", "snapshot-intake.py"))
        src = si["source_of"]
        self.assertEqual(src("crdb1.public=c.s_snap1=/t/a=b/schema-1.yaml", rq=False),
                         ("crdb1.public", "c.s_snap1", "/t/a=b/schema-1.yaml", ()))   # files: a path may hold "="
        self.assertEqual(src("p=c.s=/t/a=b/x.yaml=shop.1.public"),
                         ("p", "c.s", "/t/a=b/x.yaml", ("shop.1", "public")))          # the last dot splits db.schema
        self.assertEqual(src("p=c.s=/t/a=b/x.yaml"), ("p", "c.s", "/t/a=b/x.yaml", ()))   # a path's "=", no db part
        for bad in ("p=c.s=/t/x.yaml", "p=c.s=/t/x.yaml=shop", "p=c.s=/t/x.yaml=.public", "p=c.s=/t/x.yaml=shop."):
            self.assertEqual(src(bad)[3], (), bad)
        with self.assertRaises(SystemExit):
            si["main"](["--profile", "p", "--warehouse", "w", "--mode", "remote_query", "--connection", "c",
                        "--source", "p=c.s=/t/x.yaml", "--out", "/dev/null"])

    def test_snapshot_intake_shared_refuses_differing_schemas(self):
        import runpy
        from types import SimpleNamespace
        si = runpy.run_path(os.path.join(os.path.dirname(__file__), "..", "scripts", "snapshot-intake.py"))
        with tempfile.TemporaryDirectory() as w:
            for i, extra in ((1, ""), (2, "  - {name: x, type: int}\n")):
                with open(os.path.join(w, f"s{i}.yaml"), "w") as f:
                    f.write("tables:\n- name: t\n  columns:\n  - {name: id, type: long}\n" + extra)
            a = SimpleNamespace(source=[f"p{i}=c.s=" + os.path.join(w, f"s{i}.yaml") for i in (1, 2)],
                                volume="/V", format="csv", shared="c.snap", binhex=False)
            with self.assertRaises(SystemExit):
                si["shared"](None, a, {})
        with self.assertRaises(SystemExit):   # --shared is files' only
            si["main"](["--profile", "p", "--warehouse", "w", "--mode", "table", "--shared", "c.s",
                        "--source", "p=c.s=/t/x.yaml", "--out", "/dev/null"])

    def test_replay_reads_keep_before_images_and_claim_history(self):
        from types import SimpleNamespace

        from zerobus_debezium import engines
        rq = parse("--engine", "cockroachdb", "--silver", "merge", "--snap", "remote_query")
        self.assertTrue(rq.before)
        self.assertNotIn("before", rq.drop_fields.split(","))
        self.assertIn("source", rq.drop_fields.split(","))
        files = parse("--engine", "cockroachdb", "--silver", "merge")
        self.assertFalse(files.before)
        self.assertIn("before", files.drop_fields.split(","))
        self.assertIn("BEFORE: CockroachDB (include.diff), PostgreSQL",
                      settings.check(parse("--engine", "db2", "--before")))
        pg = parse("--engine", "postgres", "--silver", "merge", "--snap", "remote_query")   # before images on too
        self.assertTrue(pg.before)
        self.assertNotIn("before", pg.drop_fields.split(","))
        self.assertNotIn("source", pg.drop_fields.split(","))   # its events are ordered by source.lsn
        self.assertFalse(parse("--engine", "postgres").before)
        full = engines.get("postgres").capture({"full": True}, "s", ["a", "b"])[0][1]
        self.assertIn('ALTER TABLE s."a" REPLICA IDENTITY FULL; ALTER TABLE s."b" REPLICA IDENTITY FULL;', full)
        self.assertNotIn("relreplident", full)   # every table, a key or not
        self.assertIn("relreplident", engines.get("postgres").capture({}, "s", ["a"])[0][1])   # else a keyless one
        diff = "cockroachdb.changefeed.include.diff"
        self.assertEqual(engines.get("cockroachdb").props({"user": "root", "diff": True})[diff], "true")
        self.assertEqual(engines.get("cockroachdb").props({"user": "root"})[diff], "false")
        seen, old = [], run_claims.each
        v = SimpleNamespace(s=rq, keyed={"customers"}, hs=HIST_SUFFIX)
        set_sources(v)
        run_claims.each = lambda v, name, *a: seen.append(name)
        try:
            run_claims.history(v, "customers")
        finally:
            run_claims.each = old
        self.assertEqual(seen, ["history-customers__history"])   # claimed, as with an exact snapshot

    def test_replay_history_is_observed_with_its_limit_not_claimed(self):
        from types import SimpleNamespace
        seen, old = [], run_claims.cmp_hist
        v = SimpleNamespace(s=parse("--engine", "cockroachdb", "--silver", "merge", "--snap", "remote_query",
                                    "--no-before"), keyed={"customers"}, hs=HIST_SUFFIX, dbs=[SimpleNamespace(i=1, database="shop1")],
                            use=lambda i: None, observe=lambda n, t: seen.append(("observe", n, t)),
                            claim=lambda n, ok, t: seen.append(("claim", n, ok)))
        set_sources(v)
        run_claims.cmp_hist = lambda v, t, ht: (False, "17 16 1")
        try:
            run_claims.history(v, "customers")
            run_claims.history(v, "audit")   # keyless here: no history
        finally:
            run_claims.cmp_hist = old
        self.assertEqual([x[:2] for x in seen], [("observe", "history-customers__history")])
        self.assertIn("differs (a replay snapshot", seen[0][2])
        self.assertIn("known limit", seen[0][2])

    def test_export_goes_to_the_store_in_silvers_layout(self):
        from types import SimpleNamespace
        from zerobus_debezium import names
        n, sent, went = names.of("rlee", "cockroachdb", "shop", 1764400000), [], []

        def src(sql):
            sent.append(sql)
            return "table_name\tcolumn_name\tdata_type\nitems\tid\tbigint\nitems\tamount\tnumeric\n"
        v = SimpleNamespace(s=parse(*OBJ), n=n, dbs=[SimpleNamespace(i=1, database="db1", t_hlc="1764400000.0")],
                            tables=["items"], destp={1: "crdb1.public"}, use=lambda i: None, src=src,
                            go=lambda c, i=None: went.append(c) or "", r=SimpleNamespace(client=lambda: "sql"),
                            exported=False)
        set_sources(v)
        snapshot_export.export_snapshot(v)
        self.assertIn(f"EXPORT INTO PARQUET 'external://lfc_snap/{n.schema}/items/crdb1.public' FROM SELECT \"id\", "
                      f"\"amount\"::STRING AS \"amount\" FROM \"db1\".\"public\".\"items\" AS OF SYSTEM TIME "
                      "'1764400000.0';", sent[1])
        self.assertTrue(v.exported)
        self.assertEqual(len(went), 1)   # the connection made from the file on the VM; nothing copied off it
        self.assertIn("CREATE EXTERNAL CONNECTION lfc_snap AS '\"; head -n1 /home/u/snap.uri | tr -d '\\r\\n'", went[0])
        self.assertEqual(harness_run.snap_location(v), f"abfss://c@acct.dfs.core.windows.net/lfc/{n.schema}")

    def test_cleanup_removes_the_files_through_the_volume_or_says_they_are_left(self):
        from types import SimpleNamespace
        from zerobus_debezium import names
        from lfc_rest import uc
        n = names.of("rlee", "cockroachdb", "shop", 1764400000)
        for volume, said in ((True, "3 snapshot file(s) removed"), (False, "if anything, is left"),
                             ("403 PERMISSION_DENIED", "cleanup snapshot files: 403")):
            done, logs = [], []

            def get(path, volume=volume):
                if volume is not True:
                    raise RuntimeError(volume or "404 NOT_FOUND")
            api = SimpleNamespace(get=get, rm_tree=lambda p, keep=False: done.append(("rm_tree", p, keep)) or 3)
            v = SimpleNamespace(s=parse(*OBJ), n=n, P="podman", rd="/h", producers=[], sp_id=None, conn=None,
                                snap_schemas=[], exported=True, vol=f"/Volumes/c/{n.schema}/snapshot", api=api,
                                go=lambda *a: "0", log=logs.append)
            set_sources(v)
            old = uc.delete_schema
            uc.delete_schema = lambda api, name: done.append(("schema", name))
            try:
                run_cleanup.cleanup(v)
            finally:
                uc.delete_schema = old
            self.assertEqual([d for d in done if d[0] == "rm_tree"],
                             [("rm_tree", v.vol, True)] if volume is True else [], volume)   # not the volume's root
            self.assertEqual(done[-1][0], "schema", volume)   # the schemas still dropped
            self.assertTrue(any(said in x for x in logs), (volume, logs))

    def test_cleanup_epoch_takes_the_runs_snap(self):
        from types import SimpleNamespace
        from zerobus_debezium import destination, names
        n = names.of("rlee", "cockroachdb", "shop", 1764400000)
        old = destination.find_principal
        destination.find_principal = lambda api, name: None
        try:
            for args, exported in ((OBJ, True), (("--engine", "cockroachdb"), False)):
                v = SimpleNamespace(n=n, P="podman", s=parse(*args), api=None, go=lambda c, i=None: "")
                set_sources(v)
                run_cleanup.leftovers(v)
                self.assertEqual(v.exported, exported)
        finally:
            destination.find_principal = old


class RoundHook(unittest.TestCase):
    def test_after_rounds_1_to_3_recorded_not_claimed(self):
        from contextlib import nullcontext
        from types import SimpleNamespace

        from zerobus_debezium import names
        seen, notes = [], []

        def fanin(rnd, catalog, schema):
            seen.append((rnd, catalog, schema))
            if rnd == 2:
                raise RuntimeError("bundle run failed")
            return rnd == 1
        n = names.of("rlee", "cockroachdb", "tpch", 1764400000)
        v = SimpleNamespace(s=parse("--engine", "cockroachdb", "--silver", "merge"), n=n, round_hook=fanin,
                            observe=lambda name, text: notes.append((name, text)), claim=None)
        set_sources(v)
        ran = []
        old = (round_steps.round_trace, run_claims.settle, round_steps.silver_round1, round_steps.silver_round2, round_steps.silver_round3, round_steps.round4, round_steps.round5,
               round_steps.move, round_steps.checkpoint)
        round_steps.round_trace = lambda v, name: nullcontext()
        run_claims.settle = lambda v: ran.append("end")
        for f in ("silver_round1", "silver_round2", "silver_round3", "round4", "round5", "move", "checkpoint"):
            setattr(round_steps, f, lambda v, f=f: ran.append(f))
        try:
            round_steps.silver_rounds(v)
        finally:
            (round_steps.round_trace, run_claims.settle, round_steps.silver_round1, round_steps.silver_round2, round_steps.silver_round3, round_steps.round4, round_steps.round5,
             round_steps.move, round_steps.checkpoint) = old
        self.assertEqual(seen, [(r, "c", n.schema) for r in (1, 2, 3)])
        self.assertEqual(ran[:4], ["silver_round1", "silver_round2", "silver_round3", "move"])   # after its round's checks
        self.assertEqual([x[0] for x in notes], ["round-hook-1", "round-hook-2", "round-hook-3"])
        self.assertIn("returned True", notes[0][1])
        self.assertIn("raised RuntimeError: bundle run failed", notes[1][1])   # the run goes on
        v.round_hook, notes[:] = None, []
        round_steps.hook(v, 1)
        self.assertEqual(notes, [])

    def test_a_hook_that_wants_the_run_follows_every_round(self):
        from contextlib import nullcontext
        from types import SimpleNamespace
        from unittest import mock

        from zerobus_debezium import names
        seen, notes = [], []

        def check(rnd, catalog, schema, v=None):
            seen.append((rnd, v is run))
            return "ok"
        check.wants_vm = True
        n = names.of("rlee", "cockroachdb", "tpch", 1764400000)
        run = SimpleNamespace(s=parse("--engine", "cockroachdb", "--silver", "merge", "--phase", "2"), n=n,
                              round_hook=check, observe=lambda name, text: notes.append(name), claim=None)
        set_sources(run)
        later = SimpleNamespace(later_rounds=lambda v: [("round-3", lambda v: None), ("round-3", lambda v: None),
                                                        ("round-4", lambda v: None)])   # round-3 twice: hooked once
        with mock.patch.object(round_steps, "round_trace", lambda v, name: nullcontext()), \
                mock.patch.object(run_claims, "settle", lambda v: None), mock.patch.object(run_claims, "source_check", lambda v: None), \
                mock.patch.object(round_steps, "silver_round1", lambda v: None), \
                mock.patch.object(round_steps, "silver_round2", lambda v: None), \
                mock.patch.object(harness_run, "sources_of", lambda v: later):
            round_steps.silver_rounds(run)
        self.assertEqual(seen, [(1, True), (2, True), (3, True), (4, True)])   # the synth rounds too, given the run
        self.assertEqual(notes, ["round-hook-1", "round-hook-2", "round-hook-3", "round-hook-4"])

    def test_close_hook_before_the_cleanup_its_failure_said(self):
        from types import SimpleNamespace
        logged = []

        class Hook:
            wants_vm = True

            def __call__(self, *a, **k):
                return None

            def close(self, v):
                raise RuntimeError("pipeline busy")
        v = SimpleNamespace(round_hook=Hook(), log=logged.append)
        round_steps.close_hook(v)   # raises nothing: the cleanup still runs
        self.assertEqual(logged, ["round hook closed: raised RuntimeError: pipeline busy"])
        v.round_hook = lambda *a: None   # a plain function: nothing to close
        round_steps.close_hook(v)
        self.assertEqual(len(logged), 1)


class Yugabyte(unittest.TestCase):
    """YugabyteDB through Debezium Server's PostgreSQL connector: every table REPLICA IDENTITY FULL and the run's own
    pg_current_wal_lsn() ahead of pg_catalog on the connector's search_path."""

    def test_capture_shim_and_full_identity(self):
        from zerobus_debezium import engines
        yb = engines.get("yugabytedb")
        steps = yb.capture({"database": "shop1", "publication": "dbz_pub", "slot": "dbz_slot_1", "make_slot": True},
                           "shop1", ["a", "b"])
        (k0, shim, db0), (k1, cap, db1) = steps
        self.assertEqual((k0, db0, k1, db1), ("sql", "shop1", "sql", "shop1"))
        self.assertIn(f"FUNCTION {engines.YB_SHIM}.pg_current_wal_lsn() RETURNS pg_lsn", shim)
        self.assertIn("WHERE slot_name = 'dbz_slot_1'", shim)   # the connector's own slot
        self.assertIn("coalesce(max(confirmed_flush_lsn), '0/0')", shim)   # never NULL
        self.assertIn(f"GRANT USAGE ON SCHEMA {engines.YB_SHIM} TO PUBLIC;", shim)   # a login other than yugabyte
        self.assertIn('ALTER TABLE shop1."a" REPLICA IDENTITY FULL; ALTER TABLE shop1."b" REPLICA IDENTITY FULL;', cap)
        self.assertLess(cap.index("REPLICA IDENTITY FULL"), cap.index("pg_create_logical_replication_slot"))
        props = yb.source_properties({"host": "yugabytedb", "port": 5433, "user": "yugabyte", "password": "@SRC_PW@",
                                      "database": "shop1", "sslmode": "require", "slot": "dbz_slot_1"}, "/d", "yb1")
        self.assertEqual(props["debezium.source.driver.options"], f"-c search_path={engines.YB_SHIM},pg_catalog,public")
        self.assertEqual(props["debezium.source.database.sslmode"], "require")
        self.assertNotIn("debezium.source.driver.options", engines.get("postgres").source_properties(
            {"host": "postgres", "port": 5432, "user": "postgres", "password": "x"}, "/d", "pg1"))
        self.assertFalse(any(engines.YB_SHIM in st[1] for st in engines.get("postgres").capture({}, "s", ["a"])))
        self.assertTrue(engines.get("yugabytedb").capture({"full": False}, "s", ["a"])[1][1].startswith(
            "DO $$BEGIN PERFORM pg_advisory_xact_lock(hashtext('lfc_capture:dbz_publication')); "
            "ALTER TABLE s.\"a\" REPLICA IDENTITY FULL;"))   # FULL with --no-before too: CHANGE is refused

    def test_names_and_order(self):
        self.assertEqual((SQLD["yugabytedb"], harness_run.LABEL["yugabytedb"], harness_run.LOGIN["yugabytedb"]),
                         ("pg", "YugabyteDB", ("yugabyte", 5433)))
        e, _, replay = harness_run.ordering("yugabytedb")
        self.assertEqual((e.seq, replay), ("ts_ns", harness_run.REPLAY_NS))   # by ts_ns, as CockroachDB: replays look back


class Observe(unittest.TestCase):
    def test_observe_takes_the_rounds_before_round_3(self):
        self.assertEqual(settings.check(parse("--engine", "postgres", "--observe", "2")), "")
        self.assertEqual(parse("--engine", "postgres").observe, 0)
        self.assertEqual(settings.check(parse("--engine", "postgres", "--observe", "1", "--phase", "2")), "")
        for bad in (["--observe", "3"], ["--observe", "1", "--rounds", "0"],   # round 3 on, no rounds: pinned
                    ["--observe", "2", "--phase", "2"],                      # rounds 1 and 2 only: never pinned
                    ["--observe", "1", "--plan", "auto"]):                   # a plan's checks: its tables built
            self.assertIn("OBSERVE:", settings.check(parse("--engine", "postgres", *bad)))

    def test_a_keyless_table_left_out_is_observed_not_claimed(self):
        from types import SimpleNamespace
        seen, claims = [], []
        v = SimpleNamespace(left_out={"events"}, gold="g", observe=lambda c, d: seen.append(c),
                            claim=lambda *a: claims.append(a))
        run_claims.same(v, "events", 1)
        run_claims.gold(v, 1)
        self.assertEqual((seen, claims), (["silver-events-1", "gold-1"], []))


class Park(unittest.TestCase):
    @staticmethod
    def _v(engine="sqlserver", go=None, back="5000\t100\t1\t0\t0", dbs=None, producers=("dbz-1", "dbz-2"),
           fail_stop=False):
        from types import SimpleNamespace
        ran, sql = [], []
        def run_sql(text, db="", *a):
            sql.append((text, db))
            if fail_stop and "sp_cdc_stop_job" in text:
                raise RuntimeError("login failed")
            return back
        dbs = dbs or [SimpleNamespace(database="tpce", schema=f"tpce{i}") for i in (1, 2)]
        v = SimpleNamespace(s=parse("--engine", engine), producers=list(producers), dbs=dbs,
                            r=SimpleNamespace(sql=run_sql), P="podman", go=go or (lambda cmd: ran.append(cmd) or ""))
        set_sources(v)
        return v, ran, sql

    def test_a_kept_run_stops_its_producers_and_capture_job_once_a_database(self):
        v, ran, sql = self._v()
        said = run_cleanup.park(v)
        self.assertEqual(ran, ["podman stop --ignore dbz-1 dbz-2 >/dev/null"])
        self.assertEqual([d for _, d in sql], ["master", "tpce"])          # two schemas of one database: one stop and
        self.assertEqual(sql[0][0].count("sp_cdc_stop_job"), 1)            # wait, then one read-back
        self.assertIn("WHILE @k < 900 AND EXISTS", sql[0][0])
        self.assertNotIn("sp_cdc_stop_job", sql[1][0]); self.assertNotIn("WAITFOR", sql[1][0])
        self.assertIn("podman start dbz-1 dbz-2 resumes them", said[0])
        self.assertTrue(said[1].startswith("tpce: capture job stopped"))

    def test_stopped_only_when_the_read_back_says_so(self):
        v, _, _ = self._v(back="5000\t100\t1\t0\t1")                   # still running
        self.assertEqual(run_cleanup.park(v)[1], "tpce: capture job not stopped: it reads back 5000,100,1,0,1")
        v, _, _ = self._v(back="")                                         # no job
        self.assertEqual(run_cleanup.park(v)[1], "tpce: capture job not stopped: no capture job read back")

    def test_many_databases_each_stopped_by_name_one_wait_then_each_read_back(self):
        from types import SimpleNamespace
        v, _, sql = self._v(dbs=[SimpleNamespace(database=f"db{i}", schema="dbo") for i in (1, 2, 3)])
        said = run_cleanup.park(v)
        for d in ("db1", "db2", "db3"):                                    # each its own TRY, no USE between them
            self.assertIn(f"c.database_id = DB_ID(N'{d}') AND", sql[0][0])   # asked only when it runs
            self.assertIn(f") EXEC [{d}].sys.sp_cdc_stop_job", sql[0][0])
        self.assertNotIn("USE [", sql[0][0])
        self.assertIn("IN (DB_ID(N'db1'), DB_ID(N'db2'), DB_ID(N'db3'))", sql[0][0])   # one wait for them all
        self.assertEqual(sql[0][0].count("WAITFOR"), 1)
        self.assertEqual([(d, "USE [" + d + "]" in x) for x, d in sql[1:]], [("db1", True), ("db2", True), ("db3", True)])
        self.assertEqual(len(said), 4)

    def test_a_failed_stop_batch_still_reads_each_database_back(self):
        v, _, sql = self._v(fail_stop=True, back="5000\t100\t1\t0\t1")
        said = run_cleanup.park(v)
        self.assertEqual([d for _, d in sql], ["master", "tpce"])          # the batch from master, then the read-back
        self.assertEqual(said[1], "tpce: capture job not stopped: it reads back 5000,100,1,0,1 (the stop batch: login failed)")
        v, _, _ = self._v(fail_stop=True)                                  # stopped after all: said as stopped
        self.assertTrue(run_cleanup.park(v)[1].startswith("tpce: capture job stopped"))

    def test_a_failed_step_is_said_and_the_rest_goes_on(self):
        def boom(cmd):
            raise RuntimeError("no such container")
        v, _, sql = self._v(go=boom)
        said = run_cleanup.park(v)
        self.assertTrue(said[0].startswith("producers not stopped: no such container"))
        self.assertEqual(len(sql), 2)
        v, _, sql = self._v(engine="postgres", producers=())
        self.assertEqual((run_cleanup.park(v), sql), ([], []))                     # nothing to park

if __name__ == "__main__":
    unittest.main()


class PlanSnapshots(unittest.TestCase):
    """vm takes each table's snapshot by the plan's method (the one planner's size rule): a big table by the run's
    --snap, a small one by remote_query, each method once a source through workspace.snapshot."""

    def test_each_table_by_its_plan_method_one_call_a_method_a_source(self):
        from types import SimpleNamespace
        from unittest import mock

        from lfc_change_source import qbc
        from zerobus_debezium import names, workspace
        made, calls = [], []
        s = parse("--engine", "sqlserver", "--ag", "--nsrc", "2", "--snap", "jdbc", "--change-source-package", "pkg")
        self.assertEqual(settings.check(s), "")
        plan = {"tables": {"trade": {"route": {"snapshot_by": "jdbc"}}, "broker": {"route": {"snapshot_by": "remote_query"}}}}
        v = SimpleNamespace(s=s, n=names.of("rlee", "sqlserver", "tpce", 1764400000), api=SimpleNamespace(host="h"),
                            dbs=[SimpleNamespace(i=i, database=f"tpce{i}", schema="dbo") for i in (1, 2)],
                            tables=["Trade", "broker"], rd="/r", me="me@x", go=lambda c, i=None: "pw\n", conn="ms-conn",
                            link=lambda *a: None, log=lambda m: None, claim=lambda *a: True, qbc=[], plan_now=plan,
                            file=lambda n: n, wh=None, T="`c`.`s`")
        set_sources(v)

        def snap(api, wh, engine, how, conn, cat, sch, name, tables, keys, nb, pkg, at_once=1):
            calls.append((how, conn, sch, tables, nb, pkg, at_once))
            return {"state": "COMPLETED", "seconds": 1, "tables": {t: t for t in tables}}
        with mock.patch.object(uc, "create_connection", side_effect=lambda api, body: made.append(body)), \
                mock.patch.object(workspace, "snapshot", side_effect=snap), \
                mock.patch.object(qbc, "keys_from_tsv", return_value={}), \
                mock.patch.object(control, "snapshot_runs", return_value=None):
            snapshot_tables.plan_snapshots(v)
        self.assertEqual(len(made), 1)   # one TYPE JDBC connection, read-only on the secondary
        self.assertTrue(made[0]["options"]["url"].endswith(";applicationIntent=ReadOnly"))
        calls.sort(key=lambda c: (c[2], c[0] != "jdbc"))   # the sources at once: in any order
        self.assertEqual([(c[0], c[1], c[2]) for c in calls], [
            ("jdbc", made[0]["name"], "rlee_mssql_tpce_dbz_1764400000_snap1"),
            ("remote_query", "ms-conn", "rlee_mssql_tpce_dbz_1764400000_snap1"),
            ("jdbc", made[0]["name"], "rlee_mssql_tpce_dbz_1764400000_snap2"),
            ("remote_query", "ms-conn", "rlee_mssql_tpce_dbz_1764400000_snap2")])
        self.assertEqual(calls[0][3], {"Trade": ("tpce1", "tpce1.dbo", "Trade")})   # on master: database.schema.table
        self.assertEqual(calls[1][3], {"broker": ("tpce1", "dbo", "broker")})
        self.assertEqual((calls[0][4], calls[0][5]), ("/Users/me@x/jdbc_snapshot", "pkg"))
        from lfc_change_source import source_cap
        self.assertEqual(calls[0][6], source_cap.cap("ms-conn") // 2)   # 2 jdbc jobs at once: each half the cap

    def test_the_size_rule_stays_on_but_an_export_takes_every_table(self):
        from types import SimpleNamespace
        v = SimpleNamespace(s=parse("--engine", "sqlserver", "--snap", "qbc", "--small-max-bytes", "300000"),
                            tables=["trade"], hist=None)
        set_sources(v)
        pol = routing_policy.plan_policy(v)
        self.assertEqual((pol["snapshot_method"], pol["snapshot_small_bytes"]), ("qbc", 300000))
        self.assertNotIn("snapshot_small", pol)   # the planner's own: small tables remote_query
        v.s = parse("--engine", "sqlserver", "--snap", "files")
        self.assertEqual(routing_policy.plan_policy(v)["snapshot_small"], "")

    def test_jdbc_needs_the_package(self):
        self.assertIn("--change-source-package", settings.check(parse("--engine", "sqlserver", "--snap", "jdbc")))


class SilverByGroup(unittest.TestCase):
    """SILVER_BY=group: one silver table a table group in the run's schema, every source a member."""

    def test_merge_or_pipeline_only_so_far(self):
        ok = parse("--engine", "sqlserver", "--silver", "merge", "--nsrc", "2", "--silver-by", "group")
        self.assertEqual(settings.check(ok), "")
        self.assertEqual(settings.check(parse("--engine", "sqlserver", "--silver", "pipeline", "--nsrc", "2",
                                              "--silver-by", "group")), "")   # n:1 AUTO CDC: one pipeline
        for extra in (("--silver", "composite"), ("--pipes", "2", "--split"), ("--observe", "2")):
            self.assertIn("SILVER_BY", settings.check(parse("--engine", "sqlserver", "--silver", "merge", "--nsrc", "2",
                                                            "--silver-by", "group", *extra)), extra)
        self.assertIn("SILVER_BY", settings.check(parse("--engine", "sqlserver", "--silver-by", "x")))

    def test_group_by_default_where_it_covers_the_run(self):
        merge2 = ("--silver", "merge", "--nsrc", "2")
        self.assertTrue(settings.by_group(parse("--engine", "sqlserver", *merge2)))   # ROUNDS=3
        self.assertTrue(settings.by_group(parse("--engine", "postgres", *merge2, "--rounds", "3")))
        self.assertTrue(settings.by_group(parse("--engine", "postgres", *merge2)))   # ROUNDS=5: schema change, checkpoint
        for e, more in (("sqlserver", ("--nsrc", "1")), ("sqlserver", ("--silver", "pipeline")),
                        ("sqlserver", ("--observe", "1")),
                        ("sqlserver", ("--pipes", "2", "--split"))):
            self.assertFalse(settings.by_group(parse("--engine", e, *merge2, *more)), (e, more))
        self.assertEqual(settings.check(parse("--engine", "sqlserver", *merge2)), "")   # not given: settled later

    def test_the_tables_settle_the_default(self):
        from unittest import mock
        v, srcs = self.fake()
        v.s, v.observe, v.r = parse("--engine", "sqlserver", "--silver", "merge", "--nsrc", "2"), mock.Mock(), mock.Mock()
        with mock.patch.object(change_sources, "sources", lambda v, i: srcs[i]):
            change_sources.settle_silver_by(v)
        self.assertEqual((v.s.silver_by, v.r.s), ("group", v.s))
        v.s = parse("--engine", "sqlserver", "--silver", "merge", "--nsrc", "2")
        keyless = {i: {"t": CdcLog(v.destp[i], "l", "t", f"{v.destp[i]}.t", [], {"id": "INT"}, seq="lsn")}
                   for i in (1, 2)}
        with mock.patch.object(change_sources, "sources", lambda v, i: keyless[i]):
            change_sources.settle_silver_by(v)
        self.assertEqual(v.s.silver_by, "source")   # a keyless table makes no group
        self.assertIn("keyless", v.observe.call_args[0][1])
        v.s = parse("--engine", "sqlserver", "--silver", "merge", "--nsrc", "2", "--silver-by", "group")
        change_sources.settle_silver_by(v)   # given: kept
        self.assertEqual(v.s.silver_by, "group")

    def fake(self):
        from types import SimpleNamespace
        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        v = SimpleNamespace(s=parse("--engine", "sqlserver", "--catalog", "c", "--silver", "merge", "--nsrc", "2",
                                    "--silver-by", "group"),
                            dbs=[SimpleNamespace(i=1), SimpleNamespace(i=2)], destp={1: "mssql1.d.s1", 2: "mssql1.d.s2"},
                            T="`c`.run", n=SimpleNamespace(schema="run"), fk_mode=None,   # as Vm quotes T
                            extra={i: {"t": {"snapshot_table": f"`c`.`snap{i}`.`t`", "position": Position("lsn", str(i))}}
                                   for i in (1, 2)})
        set_sources(v)
        srcs = {i: {"t": CdcLog(v.destp[i], "`c`.`run`.`cdc_log`", "t", f"{v.destp[i]}.t", ["id"], {"id": "INT"},
                                seq="lsn")} for i in (1, 2)}
        return v, srcs

    def test_each_table_a_group_of_every_source(self):
        from unittest import mock
        v, srcs = self.fake()
        with mock.patch.object(change_sources, "sources", lambda v, i: srcs[i]):
            g = change_sources.group_sources(v)
        self.assertEqual(g["t"].members, {"mssql1.d.s1": "mssql1.d.s1.t", "mssql1.d.s2": "mssql1.d.s2.t"})
        self.assertEqual(g["t"].keys, ["_source", "id"])
        v.fk_mode = "apply"
        with self.assertRaises(ValueError):
            change_sources.group_sources(v)

    def test_each_members_snapshot_and_position(self):
        from lfc_change_source.contract import Position
        v, _ = self.fake()
        self.assertEqual(silver_build.group_extra(v), {"t": {
            "snapshot_table": {"mssql1.d.s1": "`c`.`snap1`.`t`", "mssql1.d.s2": "`c`.`snap2`.`t`"},
            "position": {"mssql1.d.s1": Position("lsn", "1"), "mssql1.d.s2": Position("lsn", "2")}}})

    def test_silver_is_the_runs_own_schema(self):
        v, _ = self.fake()
        self.assertEqual((harness_run.silver_of(v, 1, "t"), harness_run.silver_schemas(v)), ("`c`.`run`", []))


class OneDatabase(unittest.TestCase):
    """--one-database: one Debezium Server reads every source (a schema each of one SQL Server database)."""

    def test_one_server_every_sources_schema(self):
        from types import SimpleNamespace

        from zerobus_debezium import engines, names, source
        s = parse("--engine", "sqlserver", "--one-database", "--ag", "--nsrc", "3")
        n = names.of("rlee", "sqlserver", "tpce", 1764400000)
        r = source.Run(lambda c, i=None: "", s, n)
        dbs = [SimpleNamespace(i=i, database="tpce", schema=f"tpce{i}") for i in (1, 2, 3)]
        v = SimpleNamespace(s=s, n=n, e=engines.get("sqlserver"), r=r, dbs=dbs, tables=["trade", "broker"],
                            api=None, go=None, rd="/r", P="podman", producers=[])
        set_sources(v)
        started = []

        class Server:
            def __init__(self, *a, **k):
                started.append((a[3], a[4]))   # its properties' text, its name

            def start(self):
                pass
        old = run_in_vm.host_producer, run_in_vm.zerobus_sink
        run_in_vm.host_producer = Server
        run_in_vm.zerobus_sink = lambda *a: {}
        try:
            producers.start_producers(v, "app")
        finally:
            run_in_vm.host_producer, run_in_vm.zerobus_sink = old
        self.assertEqual([x[1] for x in started], [n.producer(1)])
        text = started[0][0]
        self.assertIn("debezium.source.table.include.list=tpce1.trade,tpce1.broker,tpce2.trade,tpce2.broker,"
                      "tpce3.trade,tpce3.broker", text)
        self.assertIn("debezium.source.database.names=tpce", text)
        self.assertIn("debezium.source.database.hostname=mssqls", text)   # the secondary
        self.assertEqual(source.db_names(s, n, 2), ("tpce", "tpce2"))


class OneDecider(unittest.TestCase):
    """vm runs the routes' one decider: every source introspected through the run's connection once, then a routing
    round over every source each silver round, the plan carried out (and on the dashboard's config pages)."""

    def test_every_source_introspected_once_then_one_round_over_them_all(self):
        from types import SimpleNamespace

        from zerobus_debezium import names
        s = parse("--engine", "sqlserver", "--one-database", "--nsrc", "2", "--silver", "merge", "--snap", "qbc")
        n = names.of("rlee", "sqlserver", "tpce", 1764400000)
        v = SimpleNamespace(s=s, n=n, conn="conn-1", T="`c`.`sch`", log_table="`c`.`sch`.cdc_log", me="me",
                            dbs=[SimpleNamespace(i=i, database="tpce", schema=f"tpce{i}") for i in (1, 2)],
                            destp={1: "mssql1.tpce.tpce1", 2: "mssql1.tpce.tpce2"}, tables=["trade", "Broker"],
                            wh=SimpleNamespace(sql=lambda q: None), decided=False, dashboards={},
                            claim=lambda *a: seen["claims"].append(a), log=lambda m: None)
        set_sources(v)
        seen = {"introspect": [], "plan": [], "capture": [], "ingest": [], "claims": []}

        def introspect_all(wh, sch, sources, e, by="", connection=None):
            seen["introspect"] += [(label, d, ss, connection) for label, d, ss, _ in sources]
            return [{"status": "ok", "run": k, "source": x[0]} for k, x in enumerate(sources)]

        def plan_sources(wh, sch, srcs, by="", policy=None):
            seen["plan"].append((srcs, policy))
            return {"round": len(seen["plan"]), "tables": {}}
        fakes = {"ddl": lambda sch: [], "introspect_all": introspect_all, "plan_sources": plan_sources,
                 "capture_run": lambda wh, sch, label, *a: seen["capture"].append(label),
                 "ingestion_run": lambda wh, sch, label, rnd, *a: seen["ingest"].append((label, rnd))}
        old = {k: getattr(control, k) for k in fakes}
        for k, f in fakes.items():
            setattr(control, k, f)
        try:
            routing_policy.decide(v)
            routing_policy.decide(v)
        finally:
            for k, f in old.items():
                setattr(control, k, f)
        self.assertEqual(seen["introspect"], [("tpce1", "tpce", "tpce1", "conn-1"), ("tpce2", "tpce", "tpce2", "conn-1")])
        self.assertEqual(seen["capture"], ["tpce1", "tpce2"])
        self.assertEqual([c[:2] for c in seen["claims"]], [("plan-1", False), ("plan-2", False)])   # nothing planned
        self.assertEqual(seen["ingest"], [("tpce1", 1), ("tpce2", 1)])   # once, at the first round
        srcs, pol = seen["plan"][1]
        self.assertEqual(srcs, {"tpce1": {"log": "`c`.`sch`.cdc_log", "prefix": "mssql1.tpce.tpce1.",
                                          "tables": ["trade", "Broker"]},   # the run's tables in scope
                                "tpce2": {"log": "`c`.`sch`.cdc_log", "prefix": "mssql1.tpce.tpce2.",
                                          "tables": ["trade", "Broker"]}})
        self.assertEqual((pol["engine"], pol["snapshot_method"], pol["silver_chosen"]),
                         ("sqlserver", "qbc", {}))   # SILVER=merge: the planner's own cell

    def test_no_connection_no_plan(self):   # an engine no UC connection reads: silver plans by its policy
        from types import SimpleNamespace
        self.assertIsNone(routing_policy.decide(SimpleNamespace(conn=None)))


class GroupColumns(unittest.TestCase):
    """SILVER_BY=group: each member's source columns, for the drop it alone made; one query a source database."""

    def v(self, dbs):
        from types import SimpleNamespace
        sent = []
        rows = [("s1", "branch", "b_id"), ("s1", "branch", "b_filler"), ("s2", "branch", "b_id")]   # s2 dropped one

        class Wh:
            def sql(self, q):
                sent.append(q)
                return SimpleNamespace(collect=lambda: [r for r in rows if f"'{r[0]}'" in q])
        dbs = [SimpleNamespace(i=i, database=d, schema=s) for i, (d, s) in enumerate(dbs, 1)]
        return SimpleNamespace(conn="c", wh=Wh(), s=SimpleNamespace(engine="sqlserver"), dbs=dbs,
                               destp={1: "m1", 2: "m2"}, observe=lambda *a: None), sent

    def test_one_database_one_query_each_member_its_own(self):
        v, sent = self.v([("shop", "s1"), ("shop", "s2")])
        self.assertEqual(schema_document.group_columns(v), {"branch": {"m1": ["b_id", "b_filler"], "m2": ["b_id"]}})
        self.assertEqual(len(sent), 1)
        self.assertIn("table_schema IN ('s1', 's2')", sent[0])

    def test_a_database_a_source_a_query_each(self):
        v, sent = self.v([("shop1", "s1"), ("shop2", "s2")])
        self.assertEqual(schema_document.group_columns(v), {"branch": {"m1": ["b_id", "b_filler"], "m2": ["b_id"]}})
        self.assertEqual(len(sent), 2)



class OnSources(unittest.TestCase):
    """A step's calls on its sources, several at a time where the engine takes them, the results in the sources' order."""

    def _v(self, engine, n=20):
        from types import SimpleNamespace
        return SimpleNamespace(s=parse("--engine", engine), dbs=[SimpleNamespace(i=i) for i in range(1, n + 1)])

    def test_at_once_on_sql_server_the_results_in_order(self):
        import threading
        import time
        now, most, lock = [0], [0], threading.Lock()

        def fn(db):
            with lock:
                now[0] += 1
                most[0] = max(most[0], now[0])
            time.sleep(0.02)
            with lock:
                now[0] -= 1
            return db.i
        self.assertEqual(harness_run.on_sources(self._v("sqlserver"), fn), list(range(1, 21)))
        self.assertEqual(most[0], harness_run.SOURCE_AT_ONCE)

    def test_one_at_a_time_where_the_engine_takes_one(self):
        import threading
        seen = set()
        harness_run.on_sources(self._v("oracle", 4), lambda db: seen.add(threading.get_ident()))
        self.assertEqual(seen, {threading.get_ident()})   # in the caller's thread

    def test_every_call_ends_before_the_first_failure_is_raised(self):
        ran = []

        def fn(db):
            ran.append(db.i)
            if db.i == 2:
                raise RuntimeError("boom")
        with self.assertRaises(RuntimeError):
            harness_run.on_sources(self._v("sqlserver", 12), fn)
        self.assertEqual(sorted(ran), list(range(1, 13)))

    def test_a_round_says_each_source_whose_changes_failed(self):
        from types import SimpleNamespace
        claims = []

        def src_on(db, sql):
            if db.i == 3:
                raise RuntimeError("deadlock")
        v = SimpleNamespace(s=parse("--engine", "sqlserver"), dbs=[SimpleNamespace(i=i, database=f"d{i}") for i in (1, 2, 3)],
                            file=lambda f: f, src_on=src_on, claim=lambda *a: claims.append(a),
                            msql=lambda *a, db=None: f"-- {db.i}")
        set_sources(v)
        source_changes.round_(v, 2)
        self.assertEqual([(n, ok) for n, ok, _ in claims], [("workload-2", False)])
        self.assertIn("d3: deadlock", claims[0][2])


class IncrementalDigest(unittest.TestCase):
    """The source digests the rounds keep (option: incremental): a round moves each table's baseline by its changed
    rows' digest after less before; what it can't bound, or a source that fails, is read again."""
    COLS = [{"name": "id", "type": "integer", "primary_key": True}, {"name": "v", "type": "varchar", "length": 10}]

    def _v(self, work, touched, base, fail_on=None):
        import json
        from types import SimpleNamespace
        claims, dml = [], []
        dbs = [SimpleNamespace(i=i, database="d", schema=f"s{i}") for i in (1, 2)]
        for db in dbs:
            with open(os.path.join(work, f"m1before-{db.i}.json"), "w") as f:
                json.dump({"touched": touched}, f)

        def src_on(db, sql, srcq=False):
            if db.i == fail_on:
                raise RuntimeError("deadlock")
            dml.append(db.i)
        v = SimpleNamespace(s=parse("--engine", "sqlserver"), dbs=dbs, file=lambda f: os.path.join(work, f),
                            src_on=src_on, claim=lambda *a: claims.append(a), log=lambda m: None,
                            msql=lambda *a, db=None: "-- dml", destp={1: "p1", 2: "p2"},
                            model_tables=[{"name": t, "columns": self.COLS} for t in ("a", "b", "c")],
                            src_kept=False)
        set_sources(v)
        sig = run_claims.rendering(v, run_claims.digest_spec(v, "a", self.COLS))
        v.src_base = {(t, p): (sig, d) for (t, p), d in base.items()}
        return v, claims, dml, sig

    def _round(self, touched, base, digests, fail_on=None):
        from unittest import mock
        with tempfile.TemporaryDirectory() as w:
            v, claims, dml, sig = self._v(w, touched, base, fail_on)
            calls = []

            def td(v_, db, specs, where):   # before, then after, per source
                calls.append((db.i, sorted(where)))
                k = sum(1 for i, _ in calls if i == db.i) - 1
                return {t: digests[t][k] for t in where}
            with mock.patch.object(run_claims, "touched_digests", td):
                source_changes.round_(v, 1)
        return v, claims, calls, sig

    def test_a_round_moves_the_baseline_by_its_changed_rows(self):
        base = {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000), ("b", "p1"): (5, 50), ("b", "p2"): (5, 50)}
        v, claims, calls, sig = self._round({"a": "id = 1", "b": "", "c": None}, base,
                                            {"a": [(1, 10), (2, 25)]})
        self.assertEqual(claims, [])
        self.assertEqual(v.src_base[("a", "p1")], (sig, (101, 1015)))   # 100 - 1 + 2, 1000 - 10 + 25
        self.assertEqual(v.src_base[("b", "p2")], (sig, (5, 50)))        # "": the part leaves it alone
        self.assertNotIn(("c", "p1"), v.src_base)
        self.assertTrue(v.src_kept)
        self.assertEqual(sorted(calls), [(1, ["a"]), (1, ["a"]), (2, ["a"]), (2, ["a"])])

    def test_a_table_it_cant_bound_is_read_again(self):
        base = {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000)}
        v, _, calls, _ = self._round({"a": None}, base, {})
        self.assertEqual((v.src_base, v.src_kept), ({}, False))

    def test_a_manifest_without_touched_reads_every_table_again(self):
        base = {("a", "p1"): (100, 1000), ("b", "p1"): (5, 50)}
        v, _, _, _ = self._round(None, base, {})
        self.assertEqual(v.src_base, {})

    def test_a_source_whose_changes_fail_loses_its_baseline_only(self):
        base = {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000)}
        from unittest import mock
        with tempfile.TemporaryDirectory() as w:
            v, claims, _, sig = self._v(w, {"a": "id = 1"}, base, fail_on=2)
            seen = {}

            def td(v_, db, specs, where):   # before (1, 10), after (2, 30) on every source
                seen[db.i] = seen.get(db.i, 0) + 1
                return {"a": (1, 10) if seen[db.i] == 1 else (2, 30)}
            with mock.patch.object(run_claims, "touched_digests", td):
                source_changes.round_(v, 1)
        self.assertEqual([n for n, ok, _ in claims], ["workload-1"])
        self.assertEqual(v.src_base, {("a", "p1"): (sig, (101, 1020))})   # p1 moved; p2 failed: read again

    def test_another_rendering_is_read_again(self):
        base = {("a", "p1"): (100, 1000)}
        from unittest import mock
        with tempfile.TemporaryDirectory() as w:
            v, _, _, _ = self._v(w, {"a": "id = 1"}, base)
            v.src_base[("a", "p1")] = ("other", (100, 1000))
            with mock.patch.object(run_claims, "touched_digests", lambda *a: {}):
                source_changes.round_(v, 1)
        self.assertEqual(v.src_base, {})

    def test_source_digests_take_the_baseline_and_read_the_rest(self):
        with tempfile.TemporaryDirectory() as w:
            v, _, _, sig = self._v(w, {}, {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000), ("b", "p1"): (5, 50)})
            seen = []

            def src_on(db, sql, srcq=False):
                seen.append((db.i, sql.count("UNION ALL") + 1))
                return "g\tn\td\nb\t7\t70\n"
            v.src_on = src_on
            specs = {t: run_claims.digest_spec(v, t, self.COLS) for t in ("a", "b")}
            got = run_claims.source_digests(v, specs)
        self.assertEqual(got[("a", "p2")], (100, 1000))   # from the baseline
        self.assertEqual(got[("b", "p2")], (7, 70))      # b had none on p2: read on both
        self.assertEqual(sorted(seen), [(1, 1), (2, 1)])
        self.assertEqual(v.src_base[("b", "p1")], (sig, (7, 70)))

    def test_the_end_check_reads_every_source_in_full(self):
        with tempfile.TemporaryDirectory() as w:
            v, claims, _, _ = self._v(w, {}, {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000)})
            v.src_kept = True
            v.src_on = lambda db, sql, srcq=False: f"g\tn\td\na\t100\t{1000 if db.i == 1 else 999}\n"
            with open(v.file("schema.yaml"), "w") as f:
                yaml.safe_dump({"tables": [{"name": "a", "columns": self.COLS}]}, f)
            run_claims.source_check(v)
        self.assertEqual([(n, ok) for n, ok, _ in claims], [("source-digest", False)])
        self.assertIn("1 of 2 table-source pairs differ: a p2: kept (100, 1000), read (100, 999)", claims[0][2])

    def test_a_mismatch_on_a_kept_digest_reads_the_source_again(self):
        with tempfile.TemporaryDirectory() as w:
            v, claims, _, sig = self._v(w, {}, {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000)})
            v.src_on = lambda db, sql, srcq=False: f"g\tn\td\na\t100\t{1000 if db.i == 1 else 999}\n"
            with open(v.file("schema.yaml"), "w") as f:
                yaml.safe_dump({"tables": [{"name": "a", "columns": self.COLS}]}, f)
            got = {("a", "p1"): ((100, 1000), (100, 1000)), ("a", "p2"): ((100, 1000), (100, 999))}
            v.src_wrong, v.src_used = {}, set()
            run_claims.recheck(v, dict(got), ["a"])   # read just now, not from the baseline: nothing to read again
            self.assertEqual(v.src_wrong, {})
            v.src_used = {("a", "p1"), ("a", "p2")}
            run_claims.recheck(v, got, ["a"])
            self.assertEqual(got[("a", "p2")], ((100, 999), (100, 999)))   # the source's own digest: equal
            self.assertEqual(v.src_wrong, {("a", "p2"): "a p2: kept (100, 1000), read (100, 999)"})
            run_claims.source_check(v)   # no round moved a baseline: still reported
        self.assertEqual([(n, ok) for n, ok, _ in claims], [("source-digest", False)])
        self.assertIn("1 of 2 table-source pairs differ", claims[0][2])

    def test_a_failed_read_again_keeps_the_baseline(self):
        with tempfile.TemporaryDirectory() as w:
            v, _, _, sig = self._v(w, {}, {("a", "p1"): (100, 1000), ("a", "p2"): (100, 1000)})
            v.src_wrong, v.src_used = {}, {("a", "p1"), ("a", "p2")}

            def boom(db, sql, srcq=False):
                raise RuntimeError("timeout")
            v.src_on = boom
            with open(v.file("schema.yaml"), "w") as f:
                yaml.safe_dump({"tables": [{"name": "a", "columns": self.COLS}]}, f)
            run_claims.recheck(v, {("a", "p1"): ((100, 1000), (9, 9))}, ["a"])
        self.assertEqual(v.src_base, {("a", "p1"): (sig, (100, 1000)), ("a", "p2"): (sig, (100, 1000))})

    def test_bounded_casts_from_the_model_lengths(self):
        from types import SimpleNamespace
        v = SimpleNamespace(model_tables=[{"name": "a", "columns": self.COLS}])
        cols = [{"name": "id", "type": "integer"}, {"name": "v", "type": "varchar"}]   # the fetched schema: no length
        self.assertEqual(run_claims.digest_spec(v, "a", cols)[1], {"name": "v", "type": "text", "length": 10})

    def test_alter_reads_every_baseline_again(self):
        from types import SimpleNamespace
        v = SimpleNamespace(src_base={("a", "p1"): ("x", (1, 1))}, file=lambda f: f, i=1, gold_file="",
                            msql=lambda *a: "-- alter")
        source_changes.alter(v, 4, "ddl")
        self.assertEqual(v.src_base, {})


class DigestsFailing(unittest.TestCase):
    """same_all when digests() fails: tried again, then row by row only while that stays small."""

    def _run(self, fails, nsrc, error=RuntimeError("UC_CLIENT_EXCEPTION 504")):
        from types import SimpleNamespace
        from unittest import mock
        claims, rowwise, calls, self.waits = [], [], [0], []

        def digests(v, fast):
            calls[0] += 1
            if calls[0] <= fails:
                raise error
            return {(t, v.destp[db.i]): ((3, 9), (3, 9)) for t in fast for db in v.dbs}
        dbs = [SimpleNamespace(i=i, database="tpce", schema=f"tpce{i}") for i in range(1, nsrc + 1)]
        v = SimpleNamespace(s=parse("--engine", "sqlserver"), tables=["a", "b"], dbs=dbs,
                            destp={db.i: f"p{db.i}" for db in dbs}, log=lambda m: None,
                            claim=lambda n, ok, t: claims.append((n, ok, t)))
        set_sources(v)
        with mock.patch.object(harness_run, "schema_tables", lambda v: [{"name": "a", "columns": []}, {"name": "b", "columns": []}]), \
                mock.patch.object(run_claims, "digests", digests), mock.patch.object(vm.time, "sleep", self.waits.append), \
                mock.patch.object(run_claims, "same", lambda v, t, rnd: rowwise.append(t)):
            run_claims.same_all(v, 2)
        return claims, rowwise, calls[0]

    def test_a_failure_that_passes_is_tried_again(self):
        claims, rowwise, calls = self._run(fails=2, nsrc=200)
        self.assertEqual((calls, rowwise, self.waits), (3, [], [0, 30, 120]))
        self.assertEqual([(n, ok) for n, ok, _ in claims], [("silver-a-2", True), ("silver-b-2", True)])

    def test_still_failing_few_pairs_go_row_by_row(self):
        claims, rowwise, calls = self._run(fails=9, nsrc=3)
        self.assertEqual((calls, rowwise, claims), (3, ["a", "b"], []))
        half = run_claims.ROW_BY_ROW_MOST // 2                                     # 2 tables: exactly the most, then one past
        self.assertEqual(self._run(fails=9, nsrc=half)[1], ["a", "b"])
        self.assertEqual(self._run(fails=9, nsrc=half + 1)[1], [])

    def test_a_failure_without_a_message_is_still_a_failure(self):
        claims, rowwise, _ = self._run(fails=9, nsrc=200, error=OSError())
        self.assertEqual([ok for _, ok, _ in claims], [False, False])
        self.assertIn("digests failed 3 times (OSError)", claims[0][2])

    def test_still_failing_many_pairs_fail_saying_why(self):
        claims, rowwise, _ = self._run(fails=9, nsrc=200)
        self.assertEqual(rowwise, [])
        self.assertEqual([(n, ok) for n, ok, _ in claims], [("silver-a-2", False), ("silver-b-2", False)])
        self.assertIn("digests failed 3 times (UC_CLIENT_EXCEPTION 504)", claims[0][2])

class RoundTables(unittest.TestCase):
    """--round-tables: the change rounds touch only those tables (model-sql.py round --only), the rest stay idle."""

    def _args(self, *flags):
        import types
        seen = []
        v = types.SimpleNamespace(s=parse("--engine", "postgres", *flags), dbs=[types.SimpleNamespace(i=1, database="d")],
                                  file=lambda f: f, src_on=lambda db, sql: None, claim=lambda *a: None,
                                  msql=lambda *a, db=None: seen.append(a) or "")
        set_sources(v)
        source_changes.round_(v, 2)
        return seen[0]

    def test_only_those_tables_change(self):
        a = self._args("--round-tables", "trade,holding")
        self.assertEqual(a[a.index("--only") + 1], "trade,holding")


class HistoryClaims(unittest.TestCase):
    """round_steps.history_claims: after a checked silver round, each history table's claims; nothing for a run that
    keeps no history (no feed read, no claim)."""

    def fake(self, hist, tables=("t1", "t2")):
        from types import SimpleNamespace
        return SimpleNamespace(tables=list(tables), s=SimpleNamespace(), hist=hist)

    def test_nothing_without_history(self):
        from unittest import mock
        v = self.fake(hist=set())
        with mock.patch.object(run_claims, "feeds") as feeds, mock.patch.object(run_claims, "history") as hist:
            round_steps.history_claims(v, 2)
        feeds.assert_not_called()
        hist.assert_not_called()

    def test_each_history_table_is_claimed_after_its_feeds(self):
        from unittest import mock
        v = self.fake(hist={"t1"})
        calls = []
        with mock.patch.object(run_claims, "feeds", side_effect=lambda x: calls.append("feeds")), \
             mock.patch.object(run_claims, "history", side_effect=lambda x, t: calls.append(("history", t))), \
             mock.patch.object(run_claims, "same_hist", side_effect=lambda x, t, n: calls.append(("same", t, n))):
            round_steps.history_claims(v, 2)
        self.assertEqual(calls, ["feeds", ("history", "t1"), ("same", "t1", 2)])
