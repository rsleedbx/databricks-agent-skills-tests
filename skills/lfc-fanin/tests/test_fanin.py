"""Offline checks of lfc_fanin.fanin: names quoted part by part, what each connector type refuses, which errors
mean "not written yet", and that a connector type can be added.

    python3 -m unittest skills/lfc-fanin/tests/test_fanin.py
"""
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
for skill in ("lfc-change-source", "lfc-medallion", "lfc-routing", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", skill, "scripts"))
from lfc_fanin import fanin  # noqa: E402

SPARK = types.SimpleNamespace(sql=lambda *a, **k: types.SimpleNamespace(collect=lambda: []))


class Names(unittest.TestCase):
    def test_quoted_part_by_part(self):
        self.assertEqual(fanin.quoted("catalog-zb.s.cdc_log"), "`catalog-zb`.`s`.`cdc_log`")
        self.assertEqual(fanin.quoted("`c`.`s`.`t`"), "`c`.`s`.`t`")

    def test_not_yet_only_a_missing_volume_folder(self):
        self.assertTrue(fanin.not_yet(Exception("[PATH_NOT_FOUND] Path does not exist: dbfs:/Volumes/c/s/v/orders")))
        self.assertFalse(fanin.not_yet(Exception("[TABLE_OR_VIEW_NOT_FOUND] `c`.`s`.`cdc_log` cannot be found")))


class Dashboard(unittest.TestCase):
    def test_first_land_deploys_it_on_each_silver_schema_once(self):
        from unittest import mock

        from lfc_log_silver import dashboard, fk, flowthrough
        srcs = [{"tag": t, "label": t, "sources": {}, "edges": {"o": ["fk"]}, "extra": {}, "snapshot_method": ""}
                for t in "ab"]   # MySQL's foreign key actions: silver by source
        spark = types.SimpleNamespace(sql=lambda *a, **k: types.SimpleNamespace(collect=lambda: [[None]]))
        p = {"name": "f", "catalog": "c", "schema": "s", "connector_type": "fanin_dbz_zbus", "log": "`c`.`d`.`cdc_log`",
             "ingestion_definition": {"dashboard_warehouse": "wh"},
             "parts": {"source_type": "MYSQL", "silver_by": "source",
                       "dashboards": {"s": "a schema of one source, before there were two"}}}
        seen, saved = [], []

        def each(w, wh, c, schemas, log, have):   # s_b fails the first time
            seen.append((wh, c, [x for x in schemas if x not in have], log))
            return {**have, **{x: "u" for x in schemas if x not in have and (x != "s_b" or len(seen) > 1)}}
        step = lambda *a, **k: {"routes": {}, "moves": [], "held": [], "silver": {}, "auto_cdc": []}  # noqa: E731
        with mock.patch.object(fanin, "dbz_sources", lambda w, p: srcs), mock.patch.object(flowthrough, "step", step), \
                mock.patch.object(fk, "with_actions", lambda s, e, n: s), mock.patch.object(dashboard, "each", each), \
                mock.patch.object(fanin, "save", lambda spark, p: saved.append(dict(p["parts"]["dashboards"]))):
            first = fanin.land(None, spark, p)["_dashboards"]
            second = fanin.land(None, spark, p)["_dashboards"]
            third = fanin.land(None, spark, p)
        self.assertEqual(seen, [("wh", "c", ["s_a", "s_b"], "`c`.`d`.`cdc_log`"), ("wh", "c", ["s_b"], "`c`.`d`.`cdc_log`")])
        old = {"s": "a schema of one source, before there were two"}   # kept, the same on every run
        self.assertEqual((first, second), ({**old, "s_a": "u"}, {**old, "s_a": "u", "s_b": "u"}))
        self.assertNotIn("_dashboards", third)   # all deployed: not asked again
        self.assertEqual(saved, [first, second])   # each change kept in _fanin, none when nothing changed

    def test_several_sources_by_table_group(self):
        from unittest import mock

        from lfc_change_source.cdc_log import CdcLog
        from lfc_change_source.contract import Position
        from lfc_log_silver import dashboard, flowthrough
        log = lambda s: CdcLog(s, "`c`.`d`.`cdc_log`", "t", f"{s}.t", ["id"], {"id": "INT"}, seq="lsn")  # noqa: E731
        srcs = [{"tag": t, "label": f"{t}.dbz", "sources": {"t": log(f"{t}.dbz")}, "edges": {}, "snapshot_method": "",
                 "extra": {"t": {"snapshot_table": f"`c`.`snap_{t}`.`t`", "position": Position("lsn", t)}}}
                for t in "ab"]
        made, calls, deployed, saved = [], [], [], []
        old = set()   # the <schema>_<source> schemas there are

        def sql(q, **k):
            made.append(q)
            if q.startswith("SHOW TABLES IN") and "LIKE" not in q:   # the tables a silver schema holds: none yet
                rows = []
            else:
                rows = ([["x"]] if q.split("'")[1] in old else []) if q.startswith(("SHOW SCHEMAS", "SHOW TABLES")) \
                    else [["9"]]
            return types.SimpleNamespace(collect=lambda: rows)
        spark = types.SimpleNamespace(sql=sql)
        p = {"name": "f", "catalog": "c", "schema": "s", "connector_type": "fanin_dbz_zbus", "log": "`c`.`d`.`cdc_log`",
             "ingestion_definition": {"dashboard_warehouse": "wh"}, "parts": {"source_type": "SQLSERVER"}}

        def step(session, schema, sources, to, policy, **k):
            calls.append((schema, sources, to, k["extra"]))
            return {"routes": {"merge": 1}, "moves": [], "held": [], "silver": {}, "auto_cdc": []}
        with mock.patch.object(fanin, "dbz_sources", lambda w, p: srcs), mock.patch.object(flowthrough, "step", step), \
                mock.patch.object(dashboard, "each", lambda w, wh, c, sch, log, have: deployed.append(sch) or {}), \
                mock.patch.object(fanin, "save", lambda spark, p: saved.append(dict(p["parts"]))):
            got = fanin.land(None, spark, p)
            self.assertEqual(saved[0]["silver_by"], "group")   # kept: later runs land the same way
            old.add("s_a")   # a fan-in that landed by source before: its n:1 views hold the names
            q = {**p, "parts": {"source_type": "SQLSERVER"}}
            self.assertFalse(fanin.silver_by(spark, q, srcs))
            self.assertEqual(q["parts"]["silver_by"], "source")
            self.assertTrue(fanin.silver_by(spark, p, srcs))   # as recorded, whatever is there now
            one = {**p, "parts": {"source_type": "SQLSERVER"}}
            self.assertFalse(fanin.silver_by(spark, one, srcs[:1]))
            self.assertNotIn("silver_by", one["parts"])   # one source: decided once there are several
            old.add("_flowthrough")   # one source's silver in the schema, then a second source: refused, said
            with self.assertRaisesRegex(ValueError, "one source's silver"):
                fanin.silver_by(spark, {**p, "parts": {"source_type": "SQLSERVER"}}, srcs)
        (schema, groups, to, extra), = calls   # one step for every source
        self.assertEqual((schema, list(groups), list(groups["t"].members)), ("`c`.`s`", ["t"], ["a.dbz", "b.dbz"]))
        self.assertEqual({m: x.value for m, x in to.items()}, {"a.dbz": "9", "b.dbz": "9"})
        self.assertEqual(extra["t"]["snapshot_table"], {"a.dbz": "`c`.`snap_a`.`t`", "b.dbz": "`c`.`snap_b`.`t`"})
        self.assertEqual(deployed, [["s"]])   # one dashboard, on the fan-in's schema
        self.assertEqual(got["_groups"]["routes"], {"merge": 1})
        self.assertFalse([q for q in made if q.startswith(("CREATE SCHEMA", "CREATE OR REPLACE VIEW"))])   # no n:1 views
        self.assertFalse(fanin.by_group(srcs, 1))   # observe rounds: by source
        self.assertFalse(fanin.by_group(srcs[:1], 0))
        keyless = [{**s, "sources": {"t": CdcLog(s["label"], "`c`.`d`.`cdc_log`", "t", f"{s['label']}.t", [],
                                                 {"id": "INT"}, seq="lsn")}} for s in srcs]
        self.assertFalse(fanin.by_group(keyless, 0))   # a table that makes no group: by source
        with self.assertRaisesRegex(ValueError, "by table group .* keyless"):   # recorded group: said, not by source
            fanin.silver_by(spark, {**p, "parts": {"silver_by": "group"}}, keyless)

    def test_create_refuses_observe_rounds_that_are_not_a_count(self):
        with self.assertRaisesRegex(ValueError, "observe_rounds 'two'"):
            fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "fanin_dbz_zbus", "observe_rounds": "two"})

    def test_create_refuses_a_history_or_silver_method_it_cannot_take(self):
        dbz = {"connector_type": "fanin_dbz_zbus"}
        with self.assertRaisesRegex(TypeError, "history 'yes'"):
            fanin.create(None, SPARK, "f", "c", "s", {**dbz, "history": "yes"})
        with self.assertRaisesRegex(ValueError, "silver_method 'auto_cdc'"):   # a job round runs no AUTO CDC pipeline
            fanin.create(None, SPARK, "f", "c", "s", {**dbz, "silver_method": "auto_cdc"})

    def test_a_round_takes_the_history_and_silver_method_given(self):
        from lfc_routing import routing
        p = {"log": "`c`.`s`.`cdc_log`", "parts": {"source_type": "POSTGRESQL"}, "ingestion_definition": {}}
        pol = fanin._dbz_policy(p, ["a", "b"])   # neither given: history kept, routing's cells
        self.assertEqual((pol.history, pol.silver_chosen), ("all", {}))
        p["ingestion_definition"] = {"history": False, "silver_method": "merge_changed"}
        pol = fanin._dbz_policy(p, {"a": 1, "b": 2}, snapshot_method="volume")
        self.assertEqual((pol.history, pol.silver_chosen, pol.snapshot_method),
                         ((), {"a": "merge_changed", "b": "merge_changed"}, "volume"))
        r = routing.log_for("a", 0, 0.0, pol)   # what the round's routing makes of it
        self.assertEqual((r.silver, r.history), ("merge_changed", False))

    def test_land_observes_its_first_runs(self):
        from unittest import mock

        from lfc_log_silver import fk, flowthrough
        srcs = [{"tag": "a", "label": "a", "sources": {}, "edges": {}, "extra": {}, "snapshot_method": ""}]
        spark = types.SimpleNamespace(sql=lambda *a, **k: types.SimpleNamespace(collect=lambda: [[None]]))
        p = {"name": "f", "catalog": "c", "schema": "s", "connector_type": "fanin_dbz_zbus", "log": "`c`.`d`.`cdc_log`",
             "ingestion_definition": {"observe_rounds": "2"}, "parts": {"source_type": "MYSQL"}}
        seen = []

        def step(*a, **k):
            seen.append(k["observe_rounds"])
            return {"routes": {"view": 1}, "moves": [], "held": [], "silver": {}, "auto_cdc": [], "left_out": ["k"],
                    "observing": {"proposed": {"merge_round": 1}}}
        with mock.patch.object(fanin, "dbz_sources", lambda w, p: srcs), mock.patch.object(flowthrough, "step", step), \
                mock.patch.object(fk, "with_actions", lambda s, e, n: s):
            got = fanin.land(None, spark, p)
        self.assertEqual(seen, [2])   # the bundle's string, as a count
        self.assertEqual((got["a"]["left_out"], got["a"]["observing"]), (["k"], {"proposed": {"merge_round": 1}}))

    def test_n_to_1_while_observed_stacks_only_what_was_made(self):
        from unittest import mock

        from lfc_log_silver import fk, flowthrough
        one = lambda keys: types.SimpleNamespace(keys=keys, columns={"id": "BIGINT"})  # noqa: E731
        srcs = [{"tag": t, "label": t, "sources": {"c": one(["id"]), "k": one([])}, "edges": {}, "extra": {},
                 "snapshot_method": ""} for t in "ab"]
        made = []
        spark = types.SimpleNamespace(sql=lambda q, **k: made.append(q) or types.SimpleNamespace(  # a new fan-in
            collect=lambda: [] if q.startswith("SHOW") else [[None]]))
        p = {"name": "f", "catalog": "c", "schema": "s", "connector_type": "fanin_dbz_zbus", "log": "`c`.`d`.`cdc_log`",
             "ingestion_definition": {"observe_rounds": "1"}, "parts": {"source_type": "MYSQL"}}
        step = lambda *a, **k: {"routes": {"view": 1}, "moves": [], "held": [], "silver": {}, "auto_cdc": [],  # noqa: E731
                                "left_out": ["k"], "observing": {}}
        with mock.patch.object(fanin, "dbz_sources", lambda w, p: srcs), mock.patch.object(flowthrough, "step", step), \
                mock.patch.object(fk, "with_actions", lambda s, e, n: s):
            fanin.land(None, spark, p)
        views = [q.split(" AS ")[0].split()[-1] for q in made if q.startswith("CREATE OR REPLACE VIEW")]
        self.assertEqual(views, ["`c`.`s`.`c`"])   # no history yet, no keyless k

    def test_n_to_1_stacks_history_only_when_history_is_on(self):
        from unittest import mock

        from lfc_log_silver import fk, flowthrough
        one = lambda keys: types.SimpleNamespace(keys=keys, columns={"id": "BIGINT"})  # noqa: E731
        srcs = [{"tag": t, "label": t, "sources": {"c": one(["id"])}, "edges": {}, "extra": {},
                 "snapshot_method": ""} for t in "ab"]
        step = lambda *a, **k: {"routes": {"view": 1}, "moves": [], "held": [], "silver": {}, "auto_cdc": []}  # noqa: E731
        for history, want in ((True, ["`c`.`s`.`c`", "`c`.`s`.`c__history`"]), (False, ["`c`.`s`.`c`"])):
            made = []
            spark = types.SimpleNamespace(sql=lambda q, made=made, **k: made.append(q) or types.SimpleNamespace(
                collect=lambda: [] if q.startswith("SHOW") else [[None]]))
            p = {"name": "f", "catalog": "c", "schema": "s", "connector_type": "fanin_dbz_zbus",
                 "log": "`c`.`d`.`cdc_log`", "ingestion_definition": {"history": history, "observe_rounds": "1"},
                 "parts": {"source_type": "MYSQL"}}
            with mock.patch.object(fanin, "dbz_sources", lambda w, p: srcs), \
                    mock.patch.object(flowthrough, "step", step), mock.patch.object(fk, "with_actions", lambda s, e, n: s):
                fanin.land(None, spark, p)
            views = [q.split(" AS ")[0].split()[-1] for q in made if q.startswith("CREATE OR REPLACE VIEW")]
            self.assertEqual(views, want, history)   # history: false builds no __history to stack

    def test_a_later_run_keeps_the_dashboards_deployed(self):   # create() makes parts afresh, then saves them
        from unittest import mock
        store = {}
        fanin.CONNECTORS["probe"] = (lambda w, s, p, d: p.update(parts={"x": 1}), lambda w, s, p: {})
        try:
            with mock.patch.object(fanin, "save", lambda spark, p: store.update(parts=dict(p["parts"]))), \
                    mock.patch.object(fanin, "load", lambda spark, c, s, n: store.get("parts", {})):
                p = fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "probe", "dashboard_warehouse": "wh"})
                self.assertNotIn("dashboards", p["parts"])   # none deployed yet
                p["parts"]["dashboards"] = {"s": "u"}   # what land() deployed and saved
                fanin.save(SPARK, p)
                off = fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "probe"})   # kept, warehouse or not
                again = fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "probe", "dashboard_warehouse": "wh"})
            self.assertEqual(off["parts"]["dashboards"], {"s": "u"})
            self.assertEqual(again["parts"], {"x": 1, "dashboards": {"s": "u"}})
            self.assertEqual(store["parts"]["dashboards"], {"s": "u"})
        finally:
            del fanin.CONNECTORS["probe"]


class Refuses(unittest.TestCase):
    def test_dbz_needs_log_volume_and_source_type(self):
        for d, why in (({}, "change_log"), ({"change_log": "c.s.l", "snapshot_volume": "/Volumes/c/s/v"}, "source_type"),
                       ({"change_log": "c.s.l", "snapshot_volume": "/tmp/x", "source_type": "SQLSERVER"}, "snapshot_volume")):
            with self.assertRaises(ValueError) as e:
                fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "fanin_dbz_zbus", **d})
            self.assertIn(why, str(e.exception))

    def test_crdb_tables_with_keys_and_their_own_folders(self):
        base = {"connector_type": "fanin_crdb_cdf", "changefeed_path": "/Volumes/c/s/v"}
        t = {"source_catalog": "shop", "source_schema": "public", "source_table": "orders"}
        for objs, why in (([{"schema": {"source_catalog": "shop", "source_schema": "public"}}], "no schema objects"),
                          ([{"table": t}], "primary_keys"),
                          ([{"table": {**t, "primary_keys": ["id"]}},
                            {"table": {**t, "source_schema": "x", "primary_keys": ["id"]}}], "share a changefeed folder")):
            with self.assertRaises(ValueError) as e:
                fanin.create(None, SPARK, "f", "c", "s", {**base, "objects": objs})
            self.assertIn(why, str(e.exception))

    def test_unknown_type_and_an_added_one(self):
        with self.assertRaises(ValueError):
            fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "nope"})
        seen = []
        fanin.CONNECTORS["probe"] = (lambda w, s, p, d: p["parts"].update(x=1), lambda w, s, p: seen.append(p) or {"x": 1})
        try:
            p = fanin.create(None, SPARK, "f", "c", "s", {"connector_type": "probe"})
            self.assertEqual((p["parts"], fanin.land(None, SPARK, p)), ({"x": 1}, {"x": 1}))
        finally:
            del fanin.CONNECTORS["probe"]


class Page(unittest.TestCase):
    def test_a_page_only_for_a_test_that_passed(self):
        import json
        import tempfile
        sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
        import fanin_page
        with tempfile.TemporaryDirectory() as d:
            w = lambda n, v: open(os.path.join(d, n), "w").write(v if isinstance(v, str) else json.dumps(v))  # noqa: E731
            w("pg-skill.json", {"skill_exit": 0, "skill_pass": 23, "skill_fail": 0})
            r = lambda n, eq: {"round": n, "fanin_job": "TERMINATED SUCCESS", "job_s": 300, "compare": {"tables": 2, "equal": eq}}  # noqa: E731
            w("pg-rounds.jsonl", json.dumps(r(1, 2)) + "\n" + json.dumps(r(2, 2)) + "\n")
            w("pg-times.json", {"skill": [{"total_s": 270, "running_s": 145}, {"total_s": 190, "running_s": 120}],
                                "fanin": [{"total_s": 260, "running_s": 140}, {"total_s": 185, "running_s": 118}]})
            w("pg-skill.md", "- Date (UTC): 2026-11-25\n- Source: PostgreSQL PostgreSQL 16.15 (Debian) on x86, image docker.io/library/postgres:16 (sha256:ab)\n"
                              "- Debezium: quay.io/debezium/server:3.7.0.Final (sha256:cd), PostgreSQL connector\n")
            folder, text = fanin_page.page(d, "pg")
            self.assertEqual(folder, "postgresql")
            self.assertIn("2026-11-25: PostgreSQL 16.15 (docker.io/library/postgres:16)", text)
            self.assertIn("all 2 tables (1 tables and their `__history`) equal to the skill's, every round", text)
            self.assertIn("| 2 | 190 (120) | 185 (118) | 300 |", text)
            self.assertIn("engine --source pg --source-type POSTGRESQL", text)
            self.assertIn("zerobus_debezium.vm", text)   # your side: vm runs PostgreSQL
            self.assertIn("--engine postgres --silver merge --model tpch --snap remote_query --keep", text)
            w("pg-rounds.jsonl", json.dumps(r(1, 2)) + "\n" + json.dumps(r(2, 1)) + "\n")   # round 2 differs
            with self.assertRaises(SystemExit):
                fanin_page.page(d, "pg")


class Harness(unittest.TestCase):
    def test_no_terminal_input_lists_not_splitting_names_and_a_passed_round(self):
        import tempfile
        import time
        sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
        import fanin_test
        t0 = time.time()
        self.assertEqual(fanin_test.run(["cat"]), 0)                        # no input: returns at once, not waiting
        self.assertLess(time.time() - t0, 5)
        with tempfile.TemporaryDirectory() as d:
            log = os.path.join(d, "log")
            fanin_test.run([sys.executable, "-c", "import sys; print(sys.argv[1])", "a.b.t1,a.b.t3"], log)
            self.assertEqual(open(log).read().strip(), "a.b.t1,a.b.t3")    # one argument, commas and all
        os.environ.pop("FANIN_SCHEMA", None)
        self.assertEqual(fanin_test.names("pg", "robertlee_pg_tpch_dbz_1795627011"), ("fanin-pg-1795627011", "fanin_pg_1795627011"))
        os.environ["CATALOG"] = "c"
        env = fanin_test.bundle_env("n", "run_s", "fan_s", "POSTGRESQL")
        self.assertEqual((env["BUNDLE_VAR_change_log"], env["BUNDLE_VAR_snapshot_volume"]), ("c.run_s.cdc_log", "/Volumes/c/run_s/snapshot"))
        ok = {"fanin_job": "TERMINATED SUCCESS", "compare": {"tables": 16, "equal": 16}}
        self.assertTrue(fanin_test.round_passed(ok))
        self.assertFalse(fanin_test.round_passed({**ok, "compare": {"tables": 16, "equal": 15}}))
        self.assertFalse(fanin_test.round_passed({**ok, "fanin_job": "INTERNAL_ERROR FAILED"}))
        self.assertFalse(fanin_test.round_passed({**ok, "compare": {"tables": 0, "equal": 0}}))

    def test_every_engine_through_vm(self):
        from pathlib import Path
        sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
        import fanin_test
        skills = Path(HERE).parent.parent
        self.assertEqual((fanin_test.vm_engine("crdb", skills), fanin_test.vm_engine("pg", skills)),
                         ("cockroachdb", "postgres"))
        self.assertEqual(fanin_test.vm_engine("nope", skills), "")
        self.assertEqual(fanin_test.ROUNDS, (1, 2, 3))   # round 3 too: the fan-in leaves the replays out (replays_ns)
        env = {"PROFILE": "p", "CATALOG": "c", "VM_IP": "203.0.113.10", "WAREHOUSE": "w"}
        old = dict(os.environ)
        os.environ.update(env)
        os.environ.pop("SSH_KEY", None)
        try:
            pg, crdb = (fanin_test.vm_args(e, Path("/tmp/o.md")) for e in ("postgres", "cockroachdb"))
            every = {fanin_test.vm_engine(s, skills): None for s in ("mysql", "mssql", "oracle", "db2", "informix", "yb")}
            every = {e: fanin_test.vm_args(e, None) for e in every}
            kept, noout = fanin_test.vm_args("cockroachdb", None, keep=True), fanin_test.vm_args("cockroachdb", None)
        finally:
            os.environ.clear()
            os.environ.update(old)
        self.assertNotIn("--keep", crdb)   # vm removes its run at the end; --keep leaves it
        self.assertIn("--keep", kept)
        self.assertNotIn("--out", noout)
        self.assertEqual(crdb[crdb.index("--model") + 1], "tpch")
        self.assertNotIn("--snap", crdb)
        self.assertEqual(pg[pg.index("--snap") + 1], "remote_query")
        from zerobus_debezium import settings, vm
        self.assertEqual(vm.refuse(settings.parse(pg)), "")   # vm runs what this test asks for
        self.assertEqual(vm.refuse(settings.parse(crdb)), "")
        self.assertEqual(sorted(every), ["db2", "informix", "mysql", "oracle", "sqlserver", "yugabytedb"])
        for e, args in every.items():
            self.assertEqual(vm.refuse(settings.parse(args)), "", e)
        self.assertEqual(every["db2"][every["db2"].index("--model") + 1], "tpcb")   # tpch's fill fails there
        self.assertNotIn("--snap", every["informix"])                                # its export's CSV files
        self.assertEqual(every["yugabytedb"][every["yugabytedb"].index("--sink") + 1], "zerobus")
        import fanin_page
        for src, eng in (("db2", "db2"), ("yb", "yugabytedb"), ("pg", "postgres")):   # the page shows what ran
            self.assertIn(" ".join(fanin_test.engine_args(eng)), fanin_page.your_side(src)[1])

    def test_a_round_waits_on_its_own_run_by_id(self):   # not the CLI's wait, which can drop on a network blip
        import tempfile
        from pathlib import Path
        from unittest import mock
        sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
        import fanin_test
        out = types.SimpleNamespace(stdout="Run URL: https://h/jobs/5/runs/972903118339879?o=1\n", stderr="")
        with tempfile.TemporaryDirectory() as d, mock.patch.object(fanin_test.subprocess, "run", return_value=out) as r, \
                mock.patch.dict(os.environ, {"PROFILE": "p"}):
            self.assertEqual(fanin_test.start_run(Path(d), {}, Path(d) / "log"), "972903118339879")
            self.assertIn("--no-wait", r.call_args[0][0])
            self.assertEqual(r.call_count, 1)   # started: never twice
        states = iter([OSError("reset"), types.SimpleNamespace(state=types.SimpleNamespace(
            life_cycle_state=types.SimpleNamespace(value="TERMINATED"), result_state=types.SimpleNamespace(value="SUCCESS")))])
        def get_run(_):
            x = next(states)
            if isinstance(x, Exception):
                raise x
            return x
        w = types.SimpleNamespace(jobs=types.SimpleNamespace(get_run=get_run))
        with mock.patch.object(fanin_test.time, "sleep"):
            self.assertEqual(fanin_test.wait_run(w, "1"), "TERMINATED SUCCESS")   # a failed read read again

    def test_each_fanin_deploys_from_its_own_bundle_folder(self):   # the CLI's state is in the folder
        import tempfile
        sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
        import fanin_test
        with tempfile.TemporaryDirectory() as d:
            old = os.environ.get("FANIN_RESULTS")
            os.environ["FANIN_RESULTS"] = d
            try:
                a, b = fanin_test.bundle_dir("fanin-crdb-1"), fanin_test.bundle_dir("fanin-mysql-2")
                (a / ".databricks").mkdir()
                self.assertEqual(fanin_test.bundle_dir("fanin-crdb-1"), a)   # its state kept for the next round
                self.assertTrue((a / ".databricks").exists())
            finally:
                os.environ.pop("FANIN_RESULTS") if old is None else os.environ.__setitem__("FANIN_RESULTS", old)
            self.assertNotEqual(a, b)
            self.assertTrue((b / "databricks.yml").exists() and not (b / ".databricks").exists())

    def test_a_round_that_raised_is_a_failed_round(self):
        import json
        import tempfile
        sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
        import fanin_test
        with tempfile.TemporaryDirectory() as d:
            old = os.environ.get("FANIN_RESULTS")
            os.environ["FANIN_RESULTS"] = d
            try:
                fanin_test.record("crdb", {"round": 3, "fanin_job": "raised RuntimeError: x", "compare": {"tables": 0, "equal": 0}})
            finally:
                os.environ.pop("FANIN_RESULTS") if old is None else os.environ.__setitem__("FANIN_RESULTS", old)
            r = json.loads(open(os.path.join(d, "crdb-rounds.jsonl")).read())
        self.assertFalse(fanin_test.round_passed(r))



class DebeziumSources(unittest.TestCase):
    def test_typed_by_the_canonical_schema_with_keyless_tables_and_foreign_key_actions(self):
        import io
        files = {
            "/V/_sources.yaml": "sources:\n  - {prefix: my1.shop, t_ns: 42, snapshot_table: c.s_snap1}\n",
            "/V/_schema/schema.yaml": """tables:
  - name: o
    columns: [{name: id, type: integer, primary_key: true}, {name: at, type: time, precision: 3},
              {name: note, type: string, default: "'n/a'"}]
  - name: l
    columns: [{name: id, type: integer, primary_key: true}, {name: o_id, type: integer}]
    fk_constraints: [{columns: [o_id], parent_table: o, parent_columns: [id], on_delete: CASCADE}]
  - name: h
    columns: [{name: x, type: integer}]
"""}
        def download(path):
            if path not in files:
                raise Exception(f"[PATH_NOT_FOUND] {path}")   # no _snapshot.tsv: the shell's Volume
            return types.SimpleNamespace(contents=io.BytesIO(files[path].encode()))
        def ls(path):
            raise Exception("[PATH_NOT_FOUND] no such folder")
        w = types.SimpleNamespace(files=types.SimpleNamespace(download=download, list_directory_contents=ls))
        p = {"log": "`c`.`zb`.`cdc_log`", "parts": {"volume": "/V", "source_type": "MYSQL"}}
        (src,) = fanin.dbz_sources(w, p)
        self.assertEqual((src["label"], src["tag"]), ("my1.shop", "my1_shop"))
        o, h = src["sources"]["o"], src["sources"]["h"]
        self.assertEqual((o.seq, o.binhex, o.cast, h.keys), ("binlog", True, "TRY_CAST", []))   # h: keyless, appended
        self.assertEqual((o.kinds, o.precision), ({"at": "time"}, {"at": 3}))                   # a time decoded
        self.assertIn("THEN CAST('n/a' AS STRING)", o.column_exprs()[2])                         # its default
        self.assertEqual(src["edges"]["l"][0]["parent"], "o")                                    # MySQL: derived
        self.assertEqual(src["extra"]["o"]["snapshot_table"], "`c`.`s_snap1`.`o`")
        self.assertEqual(src["extra"]["o"]["position"].value, "42")
        self.assertEqual((o.replays_ns, o.before), (0, False))   # a _sources.yaml without them (the shell's)
        self.assertEqual(src["snapshot_method"], "")   # ... and without the method: the engine's default

    def test_replays_and_before_images_as_the_skill_reads_the_log(self):
        import io
        files = {"/V/_sources.yaml": "sources:\n  - {prefix: crdb1.public, t_ns: 42, snapshot_table: c.s_snap1, "
                                     "replays_ns: 600000000000, before: true, snapshot_method: volume}\n",
                 "/V/_schema/schema.yaml": "tables:\n  - name: o\n    columns: [{name: id, type: integer, primary_key: true}]\n"}
        files["/V/_snapshot.tsv"] = "o\tcrdb1.public\ttable\t1\n"
        w = types.SimpleNamespace(files=types.SimpleNamespace(
            download=lambda path: types.SimpleNamespace(contents=io.BytesIO(files[path].encode())),
            list_directory_contents=lambda path: []))
        (src,) = fanin.dbz_sources(w, {"log": "`c`.`zb`.`cdc_log`", "parts": {"volume": "/V", "source_type": "COCKROACHDB"}})
        o = src["sources"]["o"]
        self.assertEqual((o.seq, o.replays_ns, o.before), ("ts_ns", 600000000000, True))
        self.assertEqual(src["snapshot_method"], "volume")   # what the fan-in's routing Policy takes

    def test_each_source_type_is_a_registry_engine_routing_takes(self):
        from lfc_change_source import snapshot
        from lfc_routing import routing
        self.assertEqual(sorted(fanin.DBZ_ENGINE.values()), sorted(snapshot.ENGINES))
        for st, e in fanin.DBZ_ENGINE.items():   # unset: the engine's default, which it takes
            pol = routing.Policy(shared_log="`c`.`s`.`cdc_log`", engine=e)
            self.assertIn(routing.snapshot_method("t", 0, pol), routing.SNAPSHOT_METHODS, st)
        with self.assertRaisesRegex(ValueError, "qbc"):   # a method the engine can't take: refused, with why (a big
            # table: a small one takes the small-table method)
            routing.snapshot_method("t", routing.SMALL_MAX_BYTES + 1,
                                    routing.Policy(shared_log="l", engine="db2", snapshot_method="qbc"))
        self.assertEqual(fanin.DBZ_SEQ["YUGABYTEDB"], "ts_ns")

    def test_mysql_foreign_keys_from_the_models_file(self):   # vm's: the connection's schema has none
        import io
        files = {"/V/_sources.yaml": "sources:\n  - {prefix: mysql1.tpch1, t_ns: 7, snapshot_table: c.s_snap1}\n",
                 "/V/_schema/schema.yaml": "tables:\n  - name: o\n    columns: [{name: id, type: integer, primary_key: true}]\n"
                                           "  - name: l\n    columns: [{name: id, type: integer, primary_key: true}, "
                                           "{name: o_id, type: integer}]\n",
                 "/V/_schema/foreign_keys.yaml": "tables:\n  - name: l\n    fk_constraints: [{columns: [o_id], "
                                                 "parent_table: o, parent_columns: [id], on_delete: CASCADE}]\n"}
        def download(path):
            if path not in files:
                raise Exception(f"[PATH_NOT_FOUND] {path}")
            return types.SimpleNamespace(contents=io.BytesIO(files[path].encode()))
        w = types.SimpleNamespace(files=types.SimpleNamespace(download=download, list_directory_contents=lambda p: []))
        (src,) = fanin.dbz_sources(w, {"log": "`c`.`zb`.`cdc_log`", "parts": {"volume": "/V", "source_type": "MYSQL"}})
        self.assertEqual(src["edges"]["l"][0]["parent"], "o")

    def test_a_table_without_rows_at_t_has_no_snapshot_table(self):   # as vm.snapshots: _snapshot.tsv's tables only
        import io
        files = {"/V/_sources.yaml": "sources:\n  - {prefix: db2a1.dbz, t_ns: 7, snapshot_table: c.s_snap1}\n",
                 "/V/_snapshot.tsv": "o\tdb2a1.dbz\ttable\t5\nh\tother.x\ttable\t1\n",
                 "/V/_schema/schema.yaml": "tables:\n  - name: o\n    columns: [{name: id, type: integer, primary_key: true}]\n"
                                           "  - name: h\n    columns: [{name: id, type: integer, primary_key: true}]\n"}
        w = types.SimpleNamespace(files=types.SimpleNamespace(
            download=lambda path: types.SimpleNamespace(contents=io.BytesIO(files[path].encode())),
            list_directory_contents=lambda path: []))
        (src,) = fanin.dbz_sources(w, {"log": "`c`.`zb`.`cdc_log`", "parts": {"volume": "/V", "source_type": "DB2"}})
        self.assertEqual(src["extra"]["o"]["snapshot_table"], "`c`.`s_snap1`.`o`")
        self.assertIsNone(src["extra"]["h"]["snapshot_table"])   # another source's row doesn't count
        self.assertEqual(src["extra"]["h"]["position"].value, "7")


if __name__ == "__main__":
    unittest.main()


class SourceDefaults(unittest.TestCase):   # B19 / D10: a catalog file's and a connection's defaults through one filter
    def test_a_function_default_is_left_out_a_literal_kept(self):
        cols = [{"name": "a", "default": "(sysutcdatetime())"}, {"name": "b", "default": "'x'"}, {"name": "c", "default": "0"},
                {"name": "d"}]
        self.assertEqual(fanin._defaults(cols), {"b": "'x'", "c": "0"})


def _spark(c, engine):
    from lfc_medallion.coltypes import spark_type
    return spark_type(c, engine)


class TemporalKinds(unittest.TestCase):   # B20 / the rebased review: the decode kind follows the declared type
    def test_a_sql_server_timestamp_declared_and_decoded_as_an_instant(self):
        from lfc_change_source import debezium
        cols = [{"name": "ts", "type": "timestamp"}]
        kind = fanin._temporal_kinds(cols, "SQLSERVER")["ts"]
        self.assertEqual(_spark(cols[0], "SQLSERVER"), "TIMESTAMP")
        self.assertEqual(kind, "timestamptz")
        sql = debezium.decode(kind, "TIMESTAMP", None, "v")
        self.assertIn("timestamp_micros", sql)                   # the epoch value as UTC wall time, no session zone
        self.assertNotIn("TIMESTAMP_NTZ'1970", sql)

    def test_other_engines_stay_without_time_zone(self):
        from lfc_change_source import debezium
        cols = [{"name": "ts", "type": "timestamp"}]
        kind = fanin._temporal_kinds(cols, "MYSQL")["ts"]
        self.assertEqual(_spark(cols[0], "MYSQL"), "TIMESTAMP_NTZ")
        self.assertEqual(kind, "timestamp")
        self.assertIn("TIMESTAMP_NTZ'1970", debezium.decode(kind, "TIMESTAMP_NTZ", None, "v"))
