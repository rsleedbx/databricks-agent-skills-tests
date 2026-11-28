"""lfc-meta-ads scripts, offline: each script's main(argv, api) on a fake lfc_rest.Rest (REST paths and JSON answers), SQL
answers from canned statement results, no workspace, no cloud, no credentials.

    python3 -m unittest -q skills/lfc-meta-ads/tests/test_meta_ads.py
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..", "scripts")
sys.path.insert(0, SCRIPTS)

import cleanup
import cost
import lfc_meta_ads as lm
import pipeline
import probe
import report
import row_parity
import run
import schedule
import schema
from lfc_rest import Rest

PIPE = "11111111-2222-3333-4444-555555555555"
UPD = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
WH = {"/api/2.0/sql/warehouses": {"warehouses": [{"id": "wh1", "state": "RUNNING", "enable_serverless_compute": True}]}}


def now_iso(minutes_ago: int = 0) -> str:
    t = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes_ago)
    return t.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def statement_reply(cols, rows):
    return {"statement_id": "s", "status": {"state": "SUCCEEDED"},
            "manifest": {"schema": {"columns": [{"name": c, "type_name": t} for c, t in cols]}},
            "result": {"data_array": rows}}


def fake(answers=None, sql=None):
    """A Rest whose answers are by path (or (method, path)); a callable answer gets (method, query, body). A path with
    no answer is NOT_FOUND. sql(statement) gives a statement's reply."""
    calls = []
    answers = {**WH, **(answers or {})}

    def do(method, path, query, body, **kw):
        calls.append((method, path, query, body))
        if method == "POST" and path == "/api/2.0/sql/statements":
            return sql(body["statement"]) if sql else statement_reply([], [])
        if (method, path) in answers:
            ans = answers[(method, path)]
        elif path in answers:
            ans = answers[path]
        else:
            raise RuntimeError(f"NOT_FOUND: {method} {path} does not exist")
        return ans(method, query, body) if callable(ans) else ans

    return Rest(do, "test", "https://ws.example.test"), calls


def run_script(main, argv, api=None):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = main(argv, api=api)
    return rc, out.getvalue(), err.getvalue()


def methods(calls, method):
    return [c for c in calls if c[0] == method]


class LibTests(unittest.TestCase):
    def test_ident_and_uuid(self):
        self.assertEqual(lm.ident("cat.sch"), "`cat`.`sch`")
        with self.assertRaises(lm.Fail):
            lm.ident("a b")
        self.assertEqual(lm.uuid_arg(PIPE), PIPE)
        with self.assertRaises(lm.Fail):
            lm.uuid_arg("not-a-uuid")

    def test_epoch_fraction_and_ms(self):
        self.assertAlmostEqual(lm.epoch("2026-01-01T00:00:00.5Z") - lm.epoch("2026-01-01T00:00:00Z"), 0.5)
        self.assertEqual(lm.epoch(1500), 1.5)
        self.assertEqual(lm.epoch(None), 0.0)

    def test_jq_numbers(self):
        self.assertEqual(lm.jqnum(12.0), "12")
        self.assertEqual(lm.jqnum(12.5), "12.5")
        self.assertEqual(lm.jq_round(2.5), 3)
        self.assertEqual(lm.jq_round(-2.5), -3)
        self.assertEqual(row_parity.pct("0", "0"), "100")
        self.assertEqual(row_parity.pct("0", "5"), "-")
        self.assertEqual(row_parity.pct("200", "99"), "49.5")

    def test_retry_only_connection_failures(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) == 1:
                raise OSError("connection reset by peer")
            return {"ok": True}

        with mock.patch("time.sleep") as sleep:
            self.assertEqual(lm._retry(flaky), {"ok": True})
        self.assertEqual(len(calls), 2)
        sleep.assert_called_once()
        with self.assertRaises(ValueError):
            lm._retry(lambda: (_ for _ in ()).throw(ValueError("bad request")))

    def test_sql_text_cells_and_failure(self):
        def sql(stmt):
            return statement_reply([("a", "STRING"), ("n", "LONG")], [["x", None]])
        api, _ = fake(sql=sql)
        self.assertEqual(lm.Sql(api).rows("SELECT 1"), [["x", ""]])

        api, _ = fake(sql=lambda s: {"statement_id": "s", "status": {"state": "FAILED", "error": {
            "error_code": "TABLE_OR_VIEW_NOT_FOUND", "message": "no table"}}})
        with self.assertRaises(lm.SqlError) as cm:
            lm.Sql(api).rows("SELECT 1")
        self.assertIn("TABLE_OR_VIEW_NOT_FOUND", str(cm.exception))

    def test_every_script_prints_usage_with_no_arguments(self):
        for mod in (pipeline, probe, run, report, schedule, cost, schema, row_parity, cleanup):
            rc, out, _ = run_script(mod.main, [])
            self.assertEqual(rc, 2, mod.__name__)
            self.assertIn(mod.__name__ + ".py", out.splitlines()[0], mod.__name__)

    def test_each_script_names_itself_in_its_first_lines(self):
        for name in ("pipeline", "probe", "run", "report", "schedule", "cost", "schema", "row_parity",
                     "cleanup"):
            with open(os.path.join(SCRIPTS, name + ".py")) as f:
                head = f.read().splitlines()[:15]
            self.assertTrue(any(name + ".py" in h for h in head), name)


class PipelineTests(unittest.TestCase):
    def test_dry_run_spec_needs_no_workspace(self):
        rc, out, _ = run_script(pipeline.main, ["--dry-run", "--connection", "c", "--account", "act_1", "--catalog",
                                                "cat", "--schema", "s", "--name", "n", "--tables", "ads,ad_insights",
                                                "--scd2", "ads", "--start-date", "2026-01-01", "--lookback", "3"])
        self.assertEqual(rc, 0)
        objs = json.loads(out)["ingestion_definition"]["objects"]
        self.assertEqual(objs[0]["table"]["table_configuration"], {"scd_type": "SCD_TYPE_2"})
        self.assertEqual(objs[1]["table"]["connector_options"]["meta_ads_options"],
                         {"start_date": "2026-01-01", "custom_insights_lookback_window": 3})

    def test_bad_account_is_usage_error(self):
        rc, out, err = run_script(pipeline.main, ["--dry-run", "--connection", "c", "--account", "1", "--catalog", "c",
                                                  "--schema", "s", "--name", "n"])
        self.assertEqual(rc, 2)
        self.assertIn("act_", err)
        self.assertIn("pipeline.py", out)

    def test_custom_report_unlisted_breakdowns_warn_on_stderr(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            json.dump({"breakdowns": ["country", "publisher_platform"]}, f)
        rc, out, err = run_script(pipeline.main, ["--dry-run", "--connection", "c", "--account", "act_1", "--catalog",
                                                  "c", "--schema", "s", "--name", "n", "--tables", "",
                                                  "--custom-report", f"cr_x={f.name}"])
        os.unlink(f.name)
        self.assertEqual(rc, 0)
        self.assertIn("not a combination Meta lists", err)
        self.assertEqual(json.loads(out)["ingestion_definition"]["objects"][0]["table"]["destination_table"], "cr_x")

    def test_create_schema_and_pipeline(self):
        api, calls = fake({"/api/2.0/pipelines": {"statuses": []},
                           ("POST", "/api/2.0/pipelines"): {"pipeline_id": PIPE},
                           ("POST", "/api/2.1/unity-catalog/schemas"): {}})
        with mock.patch("pipeline.subprocess.run") as diagram:
            rc, out, err = run_script(pipeline.main, ["--connection", "c", "--account", "act_1", "--catalog", "cat",
                                                      "--schema", "s", "--name", "n"], api=api)
        self.assertEqual(rc, 0)
        self.assertEqual(out.strip().splitlines()[-1], PIPE)
        self.assertEqual(len(methods(calls, "POST")), 2)
        diagram.assert_called_once()
        self.assertIn("created pipeline n", err)

    def test_existing_pipeline_is_updated(self):
        api, calls = fake({"/api/2.0/pipelines": {"statuses": [{"name": "n", "pipeline_id": PIPE}]},
                           "/api/2.1/unity-catalog/schemas/cat.s": {},
                           ("PUT", f"/api/2.0/pipelines/{PIPE}"): {}})
        rc, out, err = run_script(pipeline.main, ["--connection", "c", "--account", "act_1", "--catalog", "cat",
                                                  "--schema", "s", "--name", "n"], api=api)
        self.assertEqual(rc, 0)
        self.assertIn("updated pipeline n", err)
        self.assertEqual(out.strip().splitlines()[-1], PIPE)
        self.assertEqual(len(methods(calls, "PUT")), 1)


class RunReportTests(unittest.TestCase):
    def _pipeline_api(self, upd_state, extra_updates=(), flow=None):
        ms = int((dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)).timestamp() * 1000)
        events = [
            {"timestamp": now_iso(), "event_type": "update_progress", "level": "INFO", "origin": {"update_id": UPD},
             "details": {"update_progress": {"state": upd_state}}},
            {"timestamp": now_iso(), "event_type": "flow_progress", "level": "INFO",
             "origin": {"update_id": UPD, "flow_name": "cat.s.ads"},
             "details": {"flow_progress": {"status": "COMPLETED", "metrics": {"num_output_rows": 5}}}},
            {"timestamp": now_iso(), "event_type": "flow_error", "level": "WARN", "origin": {"update_id": UPD},
             "message": "[META_ADS_RATE_LIMIT_EXCEEDED] waiting"},
        ]
        if flow:
            events.append(flow)
        updates = [{"update_id": UPD, "creation_time": ms, "state": upd_state, "cause": "API_CALL"}, *extra_updates]
        return fake({
            f"/api/2.0/pipelines/{PIPE}": {"latest_updates": []},
            ("POST", f"/api/2.0/pipelines/{PIPE}/updates"): {"update_id": UPD},
            f"/api/2.0/pipelines/{PIPE}/updates/{UPD}": {"update": {"state": upd_state}},
            f"/api/2.0/pipelines/{PIPE}/updates": {"updates": updates},
            f"/api/2.0/pipelines/{PIPE}/events": {"events": events},
        })

    def test_run_completed_reports_rows_and_error_classes(self):
        api, calls = self._pipeline_api("COMPLETED")
        rc, out, err = run_script(run.main, [PIPE], api=api)
        self.assertEqual(rc, 0)
        self.assertIn(f"started update {UPD}", err)
        self.assertIn("summary: COMPLETED=1", out)
        self.assertIn("ads  COMPLETED  rows=5", out)
        self.assertIn("error classes: META_ADS_RATE_LIMIT_EXCEEDEDx1", out)
        self.assertEqual(len(methods(calls, "POST")), 1)

    def test_run_failed_says_when_the_pipeline_retries(self):
        retry = {"update_id": "bbbbbbbb-0000-0000-0000-000000000000", "creation_time": 1, "state": "RUNNING",
                 "cause": "RETRY_ON_FAILURE"}
        api, _ = self._pipeline_api("FAILED", extra_updates=[retry])
        with mock.patch("time.sleep"):
            rc, out, err = run_script(run.main, [PIPE], api=api)
        self.assertEqual(rc, 1)
        self.assertIn("RETRY_ON_FAILURE", err)
        self.assertIn("summary: FAILED=1", out)

    def test_report_no_updates_is_quiet(self):
        api, _ = fake({f"/api/2.0/pipelines/{PIPE}/updates": {"updates": []}})
        rc, out, err = run_script(report.main, [PIPE], api=api)
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertIn("no updates in the last 7 days", err)

    def test_report_unknown_update_fails(self):
        api, _ = fake({f"/api/2.0/pipelines/{PIPE}/updates": {"updates": []}})
        rc, _, err = run_script(report.main, [PIPE, "--update", UPD], api=api)
        self.assertEqual(rc, 1)
        self.assertIn("no update", err)


class ProbeTests(unittest.TestCase):
    def test_report_name(self):
        self.assertEqual(probe.report_name("/x/My Report-1.json"), "cr_my_report_1")

    def test_probe_lists_failed_and_completed_reports_and_deletes(self):
        failed = {"timestamp": now_iso(), "event_type": "flow_progress", "level": "ERROR",
                  "origin": {"update_id": UPD, "flow_name": "cat.s.cr_a"},
                  "details": {"flow_progress": {"status": "FAILED"}},
                  "error": {"exceptions": [{"message": "[META_ADS_SOURCE_API_ERROR] trace id: abc123"}]}}
        done = {"timestamp": now_iso(), "event_type": "flow_progress", "level": "INFO",
                "origin": {"update_id": UPD, "flow_name": "cat.s.cr_b"},
                "details": {"flow_progress": {"status": "COMPLETED", "metrics": {"num_output_rows": 3}}}}
        api, calls = fake({
            "/api/2.0/pipelines": {"statuses": []},
            "/api/2.1/unity-catalog/schemas/cat.s": {},
            ("POST", "/api/2.0/pipelines"): {"pipeline_id": PIPE},
            f"/api/2.0/pipelines/{PIPE}": {"latest_updates": []},
            ("POST", f"/api/2.0/pipelines/{PIPE}/updates"): {"update_id": UPD},
            f"/api/2.0/pipelines/{PIPE}/updates/{UPD}": {"update": {"state": "COMPLETED"}},
            f"/api/2.0/pipelines/{PIPE}/updates": {"updates": [{"update_id": UPD, "creation_time": 0,
                                                                "state": "COMPLETED", "cause": "API_CALL"}]},
            f"/api/2.0/pipelines/{PIPE}/events": {"events": [failed, done]},
            ("DELETE", f"/api/2.0/pipelines/{PIPE}"): {},
        })
        with tempfile.TemporaryDirectory() as d:
            files = []
            for n in ("a", "b"):
                p = os.path.join(d, f"{n}.json")
                with open(p, "w") as f:
                    json.dump({"breakdowns": []}, f)
                files.append(p)
            with mock.patch("pipeline.subprocess.run"), mock.patch("time.sleep"):
                rc, out, err = run_script(probe.main, ["--connection", "c", "--account", "act_1", "--catalog", "cat",
                                                      "--schema", "s", *files], api=api)
        self.assertEqual(rc, 0, err)
        self.assertIn("  cr_a  FAILED  META_ADS_SOURCE_API_ERROR  Meta trace id abc123", out)
        self.assertIn("  cr_b  COMPLETED  rows=3", out)
        self.assertEqual(len(methods(calls, "DELETE")), 1)


class SqlReportTests(unittest.TestCase):
    def test_schema_tsv(self):
        api, _ = fake(sql=lambda s: statement_reply(
            [("table_name", "STRING"), ("column_name", "STRING"), ("full_data_type", "STRING"),
             ("ordinal_position", "INT")], [["ads", "id", "string", "1"]]))
        rc, out, _ = run_script(schema.main, ["cat.sch", "--tables", "ads"], api=api)
        self.assertEqual(rc, 0)
        self.assertEqual(out.splitlines(), ["table\tcolumn\ttype\tposition", "ads\tid\tstring\t1"])

    def test_row_parity_report_and_target(self):
        def sql(stmt):
            return statement_reply(
                [("d", "DATE"), ("nf", "LONG"), ("nl", "LONG"), ("f0", "DOUBLE"), ("l0", "DOUBLE"),
                 ("f1", "DOUBLE"), ("l1", "DOUBLE")],
                [["2026-01-01", "10", "9", "5.0", "4.0", "3.0", "3.0"]])
        api, _ = fake(sql=sql)
        argv = ["--fivetran", "ft.s", "--lfc", "lfc.s", "--from", "2026-01-01", "--to", "2026-01-31",
                "--report", "ad_x=ads_y", "--target", "95"]
        rc, out, _ = run_script(row_parity.main, argv, api=api)
        self.assertIn("  2026-01-01  rows 10/9 90%  5.0/4.0 80%  3.0/3.0 100%", out)
        self.assertIn("UNDER TARGET", out)
        self.assertEqual(rc, 1)

    def test_row_parity_object_pair(self):
        api, _ = fake(sql=lambda s: statement_reply([("a", "LONG"), ("b", "LONG")], [["100", "96"]]))
        rc, out, _ = run_script(row_parity.main, ["--fivetran", "ft.s", "--lfc", "lfc.s", "--from", "2026-01-01",
                                                  "--to", "2026-01-31", "--object", "ad_history=ads", "--target", "95"],
                                api=api)
        self.assertIn("object ad_history -> ads: distinct ids 100/96 96%  OK", out)
        self.assertEqual(rc, 0)

    def test_cost_totals_and_per_day(self):
        def sql(stmt):
            if "count(DISTINCT usage_date)" in stmt:
                return statement_reply([("days", "LONG"), ("a", "DECIMAL"), ("b", "DECIMAL"), ("c", "DECIMAL"), ("d", "DECIMAL")],
                                       [["2", "10.000", "4.000", "6.000", "12.50"]])
            if "GROUP BY ALL" in stmt:
                return statement_reply([("d", "DATE"), ("p", "STRING"), ("s", "STRING"), ("q", "DECIMAL"),
                                        ("c", "DECIMAL")], [["2026-01-01", "p1", "SKU", "5.000", "6.25"]])
            return statement_reply([("d", "DATE"), ("q", "DECIMAL"), ("n", "LONG")], [["2026-01-01", "4.00", "1"]])
        api, _ = fake({"/api/2.1/unity-catalog/current-metastore-assignment": {"workspace_id": 123}}, sql=sql)
        rc, out, _ = run_script(cost.main, ["11111111-2222-3333-4444-555555555555", "--since", "2026-01-01"], api=api)
        self.assertEqual(rc, 0)
        self.assertIn("days=2  dbus=10.000  free_tier_dbus=4.000", out)
        self.assertIn("x30 billed_usd=188", out)
        self.assertIn("  2026-01-01  4.00  1", out)


class CleanupScheduleTests(unittest.TestCase):
    def test_cleanup_with_yes_deletes_job_then_pipeline(self):
        api, calls = fake({f"/api/2.0/pipelines/{PIPE}": {"name": "pn"}, "/api/2.1/jobs/get": {"settings": {"name": "jn"}},
                           ("POST", "/api/2.1/jobs/delete"): {}, ("DELETE", f"/api/2.0/pipelines/{PIPE}"): {}})
        rc, out, _ = run_script(cleanup.main, ["--pipeline", PIPE, "--job", "7", "--yes"], api=api)
        self.assertEqual(rc, 0)
        self.assertIn("deleted job 7", out)
        self.assertIn(f"deleted pipeline {PIPE}", out)
        self.assertEqual([c[1] for c in calls if c[0] in ("POST", "DELETE")],
                         ["/api/2.1/jobs/delete", f"/api/2.0/pipelines/{PIPE}"])

    def test_cleanup_declined_deletes_nothing(self):
        api, calls = fake({f"/api/2.0/pipelines/{PIPE}": {"name": "pn"}})
        with mock.patch("builtins.input", return_value="n"):
            rc, _, _ = run_script(cleanup.main, ["--pipeline", PIPE], api=api)
        self.assertEqual(rc, 1)
        self.assertEqual(methods(calls, "DELETE"), [])

    def test_schedule_creates_then_resets(self):
        api, calls = fake({f"/api/2.0/pipelines/{PIPE}": {"name": "pn"}, "/api/2.1/jobs/list": {"jobs": []},
                           ("POST", "/api/2.1/jobs/create"): {"job_id": 7}})
        rc, out, err = run_script(schedule.main, [PIPE, "--cron", "0 0 6 * * ?"], api=api)
        self.assertEqual(rc, 0)
        self.assertEqual(out.strip().splitlines()[-1], "7")
        body = methods(calls, "POST")[0][3]
        self.assertEqual(body["name"], "pn schedule")
        self.assertIn("created job pn schedule", err)

        api, calls = fake({f"/api/2.0/pipelines/{PIPE}": {"name": "pn"}, "/api/2.1/jobs/list": {"jobs": [{"job_id": 7}]},
                           ("POST", "/api/2.1/jobs/reset"): {}})
        rc, _, err = run_script(schedule.main, [PIPE, "--cron", "0 0 6 * * ?", "--paused"], api=api)
        self.assertEqual(rc, 0)
        self.assertEqual(methods(calls, "POST")[0][1], "/api/2.1/jobs/reset")
        self.assertIn("reset job pn schedule", err)


if __name__ == "__main__":
    unittest.main()
