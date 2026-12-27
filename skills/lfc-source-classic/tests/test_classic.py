"""lfc_classic on a fake REST: a cluster found or made or started, bash through an execution context, the engines'
scripts (CockroachDB detached, its files folder the Volume's), engines with no classic run refused.

    python3 -m unittest skills/lfc-source-classic/tests/test_classic.py
"""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SK = os.path.join(HERE, "..", "..")
for p in ("lfc-source-classic", "lfc-rest", "lfc-change-source", "lfc-source-cloud-vm"):
    sys.path.insert(0, os.path.join(SK, p, "scripts"))
from lfc_classic import engines
from lfc_rest import compute as cluster


class Fake:
    host = "https://adb-1.2.azuredatabricks.net"

    def __init__(self, clusters=(), states=("RUNNING",), out='LFC_CLASSIC {"rc": 0, "out": "x86_64\\n", "err": ""}'):
        self.clusters, self.states, self.out, self.calls = list(clusters), list(states), out, []

    def pages(self, path, key, limit=None, **q):
        self.calls.append(("pages", path))
        return iter(self.clusters)

    def get(self, path, **q):
        self.calls.append(("get", path, q))
        if path.endswith("/clusters/get"):
            return {"state": self.states.pop(0) if len(self.states) > 1 else self.states[0]}
        if path.endswith("/spark-versions"):
            return {"versions": [{"key": "16.4.x-scala2.12", "name": "16.4 LTS"}]}
        if path.endswith("/commands/status"):
            return {"status": "Finished", "results": {"resultType": "text", "data": self.out}}
        raise AssertionError(path)

    def post(self, path, body=None):
        self.calls.append(("post", path, body))
        if path.endswith("/clusters/create"):
            return {"cluster_id": "c-new"}
        if path.endswith("/contexts/create"):
            return {"id": "ctx"}
        if path.endswith("/commands/execute"):
            return {"id": "cmd"}
        return {}


class Clusters(unittest.TestCase):
    def test_made_when_missing(self):
        api = Fake()
        self.assertEqual(cluster.ensure(api, "me-crdb", "Standard_D8ds_v5", sleep=lambda s: None), "c-new")
        body = next(c[2] for c in api.calls if c[0] == "post" and c[1].endswith("/clusters/create"))
        self.assertEqual((body["cluster_name"], body["num_workers"], body["data_security_mode"],
                          body["autotermination_minutes"]), ("me-crdb", 0, "SINGLE_USER", 60))

    def test_a_terminated_one_started(self):
        api = Fake([{"cluster_name": "me-crdb", "cluster_id": "c1", "state": "TERMINATED"}],
                   states=("TERMINATED", "PENDING", "RUNNING"))
        self.assertEqual(cluster.ensure(api, "me-crdb", "x", sleep=lambda s: None), "c1")
        self.assertIn(("post", "/api/2.1/clusters/start", {"cluster_id": "c1"}), api.calls)

    def test_bash_through_a_context(self):
        api = Fake()
        with cluster.Shell(api, "c1", sleep=lambda s: None) as sh:
            self.assertEqual(sh.run("uname -m"), (0, "x86_64\n", ""))
        sent = next(c[2]["command"] for c in api.calls if c[1].endswith("/commands/execute"))
        self.assertIn("'uname -m'", sent)
        self.assertIn(("post", "/api/1.2/contexts/destroy", {"clusterId": "c1", "contextId": "ctx"}), api.calls)

    def test_a_non_zero_exit_raises_with_its_output(self):
        api = Fake(out="LFC_CLASSIC " + json.dumps({"rc": 2, "out": "", "err": "boom"}))
        with cluster.Shell(api, "c1", sleep=lambda s: None) as sh, self.assertRaisesRegex(RuntimeError, "boom"):
            sh.check("false")

    def test_spawn_in_a_kept_context(self):   # a server that writes into /Volumes stays a child of an open context
        api = Fake(out="LFC_CLASSIC_PID 4360")
        sh = cluster.Shell(api, "c1", sleep=lambda s: None, keep=True).__enter__()
        self.assertEqual(sh.spawn(["/x/cockroach", "start-single-node"], "/x/server.log"), 4360)
        sh.__exit__(None, None, None)
        self.assertNotIn("/api/1.2/contexts/destroy", [c[1] for c in api.calls])   # kept open
        with cluster.Shell(Fake(), "c1") as plain, self.assertRaises(RuntimeError):
            plain.spawn(["x"], "/l")

    def test_no_result_line(self):
        with self.assertRaises(RuntimeError):
            cluster.parsed("Traceback ...")


class SlotRecord(unittest.TestCase):
    """The slot record lfc_source_contract.driver_slot reads: the client as the VM's lfc-slot runs it (tsv)."""

    def test_record_and_its_bash(self):
        import base64
        import re
        from lfc_classic import __main__ as cli
        e = engines.get("cockroachdb")
        rec = e.slot_record("/Volumes/c/s/io/cockroachdb")
        self.assertEqual(rec["sql"][-1], "--format=tsv")
        self.assertIn("--insecure", rec["sql"])
        self.assertEqual((rec["database"].format("tpcc"), rec["files"], rec["login"]["port"]),
                         ("--database=tpcc", "/Volumes/c/s/io/cockroachdb", 26257))
        self.assertEqual(rec["ready"], e.ready())
        sh = cli.slot_record_sh("cockroachdb", rec)
        self.assertTrue(sh.endswith(f"> {cli.SLOTS}/cockroachdb.json"))
        data = re.search(r"echo (\S+) \| base64 -d", sh).group(1)
        self.assertEqual(json.loads(base64.b64decode(data)), rec)


class Engines(unittest.TestCase):
    def test_cockroach_as_the_vm_starts_it(self):
        e = engines.get("cockroachdb")
        self.assertTrue(e.version.startswith("v"))
        s = " ".join(e.argv("/Volumes/c/s/io/cockroachdb"))
        self.assertEqual(e.argv("/v")[1:3], ["start-single-node", "--insecure"])
        self.assertIn("--external-io-dir=/Volumes/c/s/io/cockroachdb", s)
        self.assertIn("--cache=2GiB", s)                       # the VM's flags
        self.assertNotIn("start-single-node --insecure --insecure", s)
        self.assertIn("--store=/local_disk0/lfc/cockroachdb/data", s)

    def test_three_nodes_on_one_driver(self):
        e = engines.get("cockroachdb")
        a = [e.argv("/v", i, 3) for i in range(3)]
        self.assertEqual({x[1] for x in a}, {"start"})
        self.assertEqual([x for x in a[2] if x.startswith(("--listen-addr", "--store", "--http-addr"))],
                         ["--listen-addr=localhost:26259", "--http-addr=localhost:8082", "--store=/local_disk0/lfc/cockroachdb/data2"])
        self.assertIn("--join=localhost:26257,localhost:26258,localhost:26259", a[0])
        self.assertIn("--cache=1GiB", a[0])   # the VM's 2 GiB each, one machine's 4 GiB split
        self.assertIn("init --insecure", e.init())

    def test_a_long_workload_run_is_detached(self):
        e = engines.get("cockroachdb")
        self.assertIn("setsid nohup", e.workload("tpcc", False, "--duration=10m", log="/tmp/w.log"))
        self.assertNotIn("nohup", e.workload("tpcc", True, "--warehouses=10"))

    def test_no_classic_run_yet_refused(self):
        with self.assertRaisesRegex(ValueError, "no recorded run"):
            engines.get("informix")
        with self.assertRaises(ValueError):
            engines.get("nosuch")


class DriverEngines(unittest.TestCase):
    """PostgreSQL, MySQL and SQL Server: Ubuntu packages, each server its own OS user on localhost, the VM's flags,
    passwords made on the driver, lfc_user's file in the slot record."""

    def test_each_server_on_localhost_as_its_own_user_with_the_vms_flags(self):
        pg, my, ms = (engines.get(n) for n in ("postgres", "mysql", "sqlserver"))
        a = pg.argv("/Volumes/c/s/io/postgres")
        self.assertEqual(a[:4], ["runuser", "-u", "postgres", "--"])
        self.assertIn("wal_level=logical", a)
        self.assertIn("listen_addresses=localhost", a)
        a = my.argv("/Volumes/c/s/io/mysql")
        self.assertIn("--user=mysql", a)
        self.assertIn("--binlog-format=ROW", a)
        self.assertIn("--gtid-mode=ON", a)
        self.assertIn("--bind-address=127.0.0.1", a)
        a = ms.argv("/Volumes/c/s/io/sqlserver")
        self.assertIn("MSSQL_AGENT_ENABLED=true", a[2])
        self.assertIn("runuser -u mssql", a[2])
        self.assertNotIn("Lfc", a[2])   # sa's password read from its file, never in the command

    def test_passwords_made_on_the_driver(self):
        for n in ("postgres", "mysql", "sqlserver"):
            e = engines.get(n)
            p = e.prepare(f"/Volumes/c/s/io/{n}")
            self.assertIn(f"{e.home}/lfc_user.pw", p)
            self.assertIn("umask 077", p)
            self.assertIn("$(cat " + e.pw("lfc_user") + ")", e.login())
            self.assertNotIn("@@PW@@'", e.login().split("sed")[0][-5:])

    def test_the_slot_record_names_lfc_users_password_file(self):
        rec = engines.get("sqlserver").slot_record("/Volumes/c/s/io/sqlserver")
        self.assertEqual(rec["login"], {"host": "localhost", "port": 1433, "user": "lfc_user",
                                        "password_file": "/local_disk0/lfc/sqlserver/lfc_user.pw"})
        self.assertEqual((rec["sql"][:2], rec["database"]), (["bash", "-c"], "{}"))

    def test_json_rows_through_the_header_line(self):
        import subprocess
        tsv_json = engines.TSV_JSON
        out = subprocess.run(["bash", "-c", tsv_json], input="a\tb\n--\t--\n1\tNULL\n", capture_output=True,
                             text=True).stdout
        self.assertEqual(json.loads(out), [{"a": "1", "b": "NULL"}])
        self.assertIn("-P null=NULL", engines.get("postgres").sql("SELECT 1", fmt="json", database="lfc"))
        self.assertIn(" -B $1", engines.get("mysql").sql("SELECT 1", fmt="json"))


class ApptainerEngines(unittest.TestCase):
    """Oracle and Db2: the VM's image as an Apptainer sandbox on local disk, root with the flags the driver allows,
    the VM's env file with the admin password from its file, the client a second exec into the sandbox."""

    def test_the_vms_image_in_a_sandbox_with_the_flags_the_driver_allows(self):
        from lfc_vm.engines import ENGINES as VM
        ora, db2 = engines.get("oracle"), engines.get("db2")
        for e in (ora, db2):
            self.assertEqual(e.image, VM[e.name].image)
            self.assertIn(f"apptainer build --sandbox {e.home}/image docker://{e.image}", e.install())
            self.assertIn("APPTAINER_CACHEDIR=/local_disk0/lfc/apptainer/cache", e.argv("/v")[2])
        a = ora.argv("/v")[2]
        self.assertIn("--no-privs --security uid:54321,gid:54321", a)
        self.assertIn("container-entrypoint.sh", a)
        self.assertIn("chown -R 54321:54321", ora.install())
        a = db2.argv("/v")[2]
        self.assertIn(f"--drop-caps {engines.DROP_CAPS}", a)
        self.assertIn("--bind /local_disk0/lfc/db2/data:/database", a)
        self.assertIn("mkdir -p /local_disk0/lfc/db2/image/database", db2.install())
        self.assertNotIn("--privileged", a)

    def test_the_env_file_takes_the_admin_password_from_its_file(self):
        for e in (engines.get("oracle"), engines.get("db2")):
            p = e.prepare(f"/Volumes/c/s/io/{e.name}")
            self.assertIn(f"pw=$(cat {e.pw('admin')})", p)
            self.assertIn("umask 077; printf", p)
            self.assertIn(f"> {e.home}/env", p)
            self.assertNotIn("Lfc", p.split("umask 077; [ -s")[0])   # no password in the text

    def test_clients_and_slot_records(self):
        ora, db2 = engines.get("oracle"), engines.get("db2")
        self.assertIn("sqlplus -s -L / as sysdba", ora.client())
        self.assertIn("ALTER SESSION SET CONTAINER = $1", ora.client())
        self.assertIn('su - db2inst1 -c "db2 -x -t -s -f $f"', db2.client())
        self.assertIn("connect to ${1:-LFCDB}", db2.client())
        self.assertEqual(ora.slot_record("/v")["login"]["port"], 1521)
        self.assertEqual(db2.slot_record("/v")["login"]["password_file"], "/local_disk0/lfc/db2/lfc_user.pw")
        self.assertIn("DB2_4K_DEVICE_SUPPORT", db2.wait())
        self.assertIn("useradd -m lfc_user", db2.login())
        self.assertIn("GRANT DBADM", db2.login())
        self.assertIn("printf 'lfc_user:%s", db2.login())          # chpasswd reads user:password
        for e in (ora, db2):                                         # stopped by the pid start() kept, no pattern
            self.assertIn(f"echo $$ > {e.home}/server.pid;", e.argv("/v")[2])
            self.assertIn(f"p=$(cat {e.home}/server.pid", e.stop())
            self.assertNotIn("pkill", e.stop())


if __name__ == "__main__":
    unittest.main()
