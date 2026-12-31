"""Offline checks of lfc_flowthrough.hot_check: the deployment record built from a vm run's synthetic gateways (no
land job, roots and no ids), the hot pipeline made once, each round waited for until the hot silver equals vm's
expected state (its latency from the round's writes), the teardown's order (stop, no active update, delete, then the
schema and folder), keep, and the result's rounds (build, warm, steady median).

    python3 -m unittest discover -s skills/lfc-flowthrough/tests
"""
import os
import sys
import unittest
from types import SimpleNamespace as NS
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_flowthrough import _skills as skills

skills.add()
from lfc_flowthrough import hot_check as hc  # noqa: E402

GWS = {"ft-gw1-1700": ("/Volumes/cat/run1/gw_staging_1/ft-gw1-1700", [0, 2]),
       "ft-gw2-1700": ("/Volumes/cat/run1/gw_staging_2/ft-gw2-1700", [1])}
SOURCES = ["tpce.tpce1", "tpce.tpce2", "tpce.tpce3"]


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


class Wh:
    def __init__(self, log):
        self.log = log

    def sql(self, text):
        self.log.append(("sql", text))
        return NS(collect=lambda: [])


def run(log, rounds=4, written=None):
    """A vm run's fake: what HotCheck reads of it."""
    api = mock.Mock()
    api.poll_until.side_effect = lambda fetch, done, **kw: log.append(("poll", "idle")) or {"state": "IDLE"}
    return NS(s=NS(catalog="cat", synth_rounds=rounds, engine="sqlserver"), n=NS(schema="run1"),
              synth=NS(sources=SOURCES), api=api, wh=Wh(log), me="jane.doe@example.com", tables=["a", "b", "c"],
              log_table="`cat`.`run1`.cdc_log", written_at=written or {}, q=None)


class Fakes:
    """The modules HotCheck calls, patched: what they were called with in self.log; hot silver behind by `lag` polls."""

    def __init__(self, test, v, lag=1, active_after_stop=False):
        self.log, self.v, self.lag, self.polls = test.log, v, lag, 0
        want = {("a", s): (10, 5) for s in SOURCES} | {("b", s): (3, 7) for s in SOURCES}
        self.want, self.hot = want, dict(want)   # the expected state (vm's source side), the hot silver's
        v.q = self.q
        p = [mock.patch("zerobus_debezium.synth_source.gateways", return_value=GWS),
             mock.patch("lfc_flowthrough.hot.ensure", side_effect=self.ensure),
             mock.patch("lfc_flowthrough.hot.hot_up", side_effect=self.hot_up),
             mock.patch("zerobus_debezium.vm.schema_tables", return_value=[
                 {"name": "a", "columns": [{"name": "k", "type": "int"}]},
                 {"name": "b", "columns": [{"name": "k", "type": "int"}]},
                 {"name": "c", "columns": [{"name": "at", "type": "time"}]}]),
             mock.patch("zerobus_debezium.vm.digest_spec", side_effect=lambda v, t, cols: cols),
             mock.patch("zerobus_debezium.vm.sources_of", return_value=NS(digests=lambda v, spec, tables, ck: {
                 k: x for k, x in want.items() if k[0] in tables})),
             mock.patch("lfc_medallion.checksum.query", side_effect=lambda spec, eng, rel, by: f"Q {rel} {by}"),
             mock.patch("lfc_change_source.pipeline.stop", side_effect=lambda api, pid: self.log.append(("stop", pid))),
             mock.patch("lfc_change_source.pipeline.get", return_value={"state": "IDLE"}),
             mock.patch("lfc_change_source.pipeline.newest_update", return_value="u9"),
             mock.patch("lfc_change_source.pipeline.get_update",
                        return_value={"state": "RUNNING" if active_after_stop else "COMPLETED"}),
             mock.patch("lfc_change_source.pipeline.delete",
                        side_effect=lambda api, pid: self.log.append(("delete", pid))),
             mock.patch("lfc_change_source.jobs.delete_folder",
                        side_effect=lambda api, path: self.log.append(("rm", path)))]
        for x in p:
            x.start()
            test.addCleanup(x.stop)

    def ensure(self, api, n, h, base, ids):
        self.log.append(("ensure", n, dict(h), base, ids))
        return "hp-1"

    def hot_up(self, w, session, d):
        self.log.append(("hot_up", d))
        return {"pipelines": {d["hot"][0]["name"]: {"flows": 2, "started": True}}, "not_auto_cdc": []}

    def q(self, text):
        self.log.append(("q", text))
        self.polls += 1
        if self.polls <= self.lag:
            raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND")   # its first update still running
        t = "a" if "`a`" in text else "b"
        return [(s, *self.hot[(t, s)]) for s in SOURCES]


class HotCheck(unittest.TestCase):
    def setUp(self):
        self.log, self.clock = [], Clock()

    def check(self, **kw):
        return hc.HotCheck(clock=self.clock, sleep=self.clock.sleep, every_s=15,
                           upload=lambda api, base: self.log.append(("upload", base)), **kw)

    def test_setup_builds_a_staging_record_with_roots_and_no_land_job(self):
        v = run(self.log, written={1: 990.0})
        Fakes(self, v)
        c = self.check()
        got = c(1, "cat", "run1", v=v)
        d = next(x[1] for x in self.log if x[0] == "hot_up")
        self.assertEqual(d["gateways"], [
            {"name": "ft-gw1-1700", "id": None, "root": GWS["ft-gw1-1700"][0], "tenants": ["tpce1", "tpce3"]},
            {"name": "ft-gw2-1700", "id": None, "root": GWS["ft-gw2-1700"][0], "tenants": ["tpce2"]}])
        self.assertEqual((d["database"], d["route"], d["control"], d["log"]),
                         ("tpce", "gateway", "run1", "`cat`.`run1`.cdc_log"))
        h = d["hot"][0]
        self.assertEqual((h["name"], h["id"], h["source"], h["flows"], h["gateways"]),
                         ("run1_hot", "hp-1", "staging", ["a", "b", "c"], ["ft-gw1-1700", "ft-gw2-1700"]))
        self.assertNotIn("land", str(d))   # no land job in the record
        kinds = [x[0] for x in self.log]
        self.assertEqual(kinds[:4], ["upload", "sql", "ensure", "hot_up"])   # folder, schema, pipeline, then its list
        self.assertIn("CREATE SCHEMA IF NOT EXISTS `cat`.`run1_hot`", self.log[1][1])
        self.assertEqual(self.log[2][1]["silver"], "run1_hot")
        self.assertEqual(self.log[0][1], "/Workspace/Users/jane.doe@example.com/.flowthrough/run1")
        self.assertIn("caught up", got)
        c(2, "cat", "run1", v=v)
        self.assertEqual([x[0] for x in self.log].count("ensure"), 1)   # made once, not a round

    def test_each_round_waits_for_the_hot_silver_and_records_its_latency(self):
        v = run(self.log, written={1: 990.0})
        f = Fakes(self, v, lag=2)   # round 1: two polls before its tables exist
        c = self.check()
        c(1, "cat", "run1", v=v)
        row = c.rows[0]
        self.assertTrue(row["caught_up"])
        self.assertEqual(row["tables"], 2)   # c has a time of day column: not compared
        self.assertEqual((row["wait_s"], row["latency_s"]), (15.0, 25.0))   # a poll of 15 s, written 10 s before
        self.assertIn(("q", "Q `cat`.`run1_hot`.`a` _source"), self.log)   # grouped by member
        f.want[("a", "tpce.tpce2")] = (11, 6)   # round 2 changes a row the hot silver never shows
        c.wait_s = 60
        v.written_at[2] = self.clock.t
        c(2, "cat", "run1", v=v)
        self.assertFalse(c.rows[1]["caught_up"])
        self.assertEqual(c.rows[1]["differs"], ["a tpce.tpce2"])
        self.assertFalse(c.result()["ok"])

    def test_last_round_stops_checks_idle_then_deletes_before_dropping(self):
        v = run(self.log, rounds=3)
        Fakes(self, v, lag=0)
        c = self.check()
        for n in (1, 2, 3):
            self.clock.t += 100
            v.written_at[n] = self.clock.t - 20
            c(n, "cat", "run1", v=v)
        tail = [x[0] if x[0] != "sql" else x[1].split(" ")[0] for x in self.log if x[0] in
                ("stop", "poll", "delete", "rm") or (x[0] == "sql" and x[1].startswith("DROP"))]
        self.assertEqual(tail, ["stop", "poll", "delete", "DROP", "rm"])
        self.assertIn(("delete", "hp-1"), self.log)
        self.assertEqual(c.teardown(), [])   # once: the harness's second call does nothing
        r = c.result()
        self.assertEqual((r["build"]["round"], r["warm"]["round"], r["measured"]),
                         (1, 2, {"latency_s": 20.0, "steady_rounds": 1}))
        self.assertTrue(r["ok"])

    def test_an_update_still_active_after_stop_is_not_deleted(self):
        v = run(self.log, rounds=1)
        Fakes(self, v, lag=0, active_after_stop=True)
        c = self.check()
        with self.assertRaisesRegex(RuntimeError, "still RUNNING after stop; not deleted"):
            c(1, "cat", "run1", v=v)
        self.assertNotIn("delete", [x[0] for x in self.log])

    def test_keep_only_stops(self):
        v = run(self.log, rounds=1)
        Fakes(self, v, lag=0)
        c = self.check(keep=True)
        c(1, "cat", "run1", v=v)
        kinds = [x[0] for x in self.log]
        self.assertIn("stop", kinds)
        self.assertNotIn("delete", kinds)
        self.assertNotIn("rm", kinds)

    def test_a_failed_setup_is_torn_down_and_not_tried_again(self):
        v = run(self.log)
        f = Fakes(self, v)
        with mock.patch("lfc_flowthrough.hot.hot_up", side_effect=ValueError("no staging")):
            c = self.check()
            with self.assertRaises(ValueError):
                c(1, "cat", "run1", v=v)
            with self.assertRaisesRegex(RuntimeError, "hot check stopped: setup: ValueError: no staging"):
                c(2, "cat", "run1", v=v)
        kinds = [x[0] for x in self.log]
        self.assertEqual(kinds.count("ensure"), 1)
        self.assertIn("delete", kinds)   # the pipeline it made goes
        self.assertFalse(c.result()["ok"])
        self.assertIn("no staging", c.result()["error"])

    def test_without_the_run_it_refuses(self):
        with self.assertRaisesRegex(ValueError, "wants_vm"):
            hc.HotCheck()(1, "cat", "run1")


if __name__ == "__main__":
    unittest.main()
