"""lfc_watch offline: a fake client answers updates, events and the staging listing like the REST API and Files API."""
import io
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_watch import core as W


def ev(ts, flow=None, status=None, level="INFO", msg="", exc=None):
    e = {"timestamp": ts, "level": level, "message": msg, "origin": {"flow_name": flow} if flow else {},
         "event_type": "flow_progress" if status else "x"}
    if status:
        e["details"] = {"flow_progress": {"status": status}}
    if exc:
        e["error"] = {"exceptions": [{"message": exc}]}
    return e


def Fake(rounds, files=None):
    """A Rest whose answers are the REST API's: updates, events (one round a check), the Files API listing."""
    i = [0]

    def do(m, path, q, body):
        upd, evs = rounds[min(i[0], len(rounds) - 1)]
        if path.endswith("/updates"):
            return {"updates": [{"state": upd}]}
        if path.endswith("/events"):
            i[0] += 1
            return {"events": evs}
        if path.startswith("/api/2.0/fs/directories"):
            return {"contents": [{"path": p, "is_directory": False, "file_size": n} for p, n in files or []]}
        return {"spec": {}}   # a pipeline that isn't a gateway
    return W.Rest(do)


def test_table_of_flow_names():
    assert W.table_of("lfcddemo.lfcddemo.intpk_cdc_flow") == ("intpk", "cdc")
    assert W.table_of("extractor_lfcddemo-azurevm-sqlserver_lfcddemo_lfcddemo_dtix_snapshot_flow") == ("dtix", "snapshot")
    assert W.table_of("extractor_x_db_s_order_lines_snapshot_flow", ["lines", "order_lines"]) == ("order_lines", "snapshot")
    assert W.table_of("something_else") is None


def test_flows_newest_state_and_errors():
    evs = [ev("2026-11-26T00:00:03Z", "c.s.intpk_cdc_flow", "RUNNING"),
           ev("2026-11-26T00:00:02Z", "c.s.intpk_cdc_flow", "STARTING"),
           ev("2026-11-26T00:00:01Z", level="ERROR", msg="update failed", exc="NO_CONNECTION_PARAMETER source_catalog")]
    state, errs = W.flows(evs)
    assert state == {"intpk": {"cdc": "RUNNING"}}
    assert errs == [(None, "NO_CONNECTION_PARAMETER source_catalog")]


def test_ready_waiting_failed():
    s = W.Status("RUNNING", {"a": {"snapshot": "COMPLETED", "cdc": "RUNNING"}, "b": {"cdc": "RUNNING"}}, wanted=("a", "b"))
    assert s.waiting() == ["b"] and not s.ready()
    s.tables["b"]["snapshot"] = "COMPLETED"
    assert s.ready()
    s.errors = [("b", "publication")]
    assert s.ready() and s.failed() == {}               # b recovered: its old error isn't a failure
    s.tables["b"]["cdc"] = "STOPPED"                    # a restart in between: waiting, not failed
    assert not s.ready() and s.failed() == {} and "b" in s.errors_seen()
    s.tables["b"]["cdc"] = "FAILED"
    assert not s.ready() and s.failed() == {"b": "publication"} and s.own_error() is None


def test_watch_until_ready_one_line_a_check():
    r1 = ("RUNNING", [ev("2026-11-26T00:00:01Z", "c.s.a_cdc_flow", "RUNNING")])
    r2 = ("RUNNING", [ev("2026-11-26T00:00:02Z", "extractor_c_s_a_snapshot_flow", "COMPLETED"), *r1[1]])
    out, slept = io.StringIO(), []
    s = W.watch(Fake([r1, r2]), "p", tables=["a"], every=60, out=out, sleep=slept.append)
    assert s.ready() and slept == [60] and len(out.getvalue().splitlines()) == 2


def test_watch_fails_fast_on_the_pipelines_own_error():
    r = ("RUNNING", [ev("2026-11-26T00:00:01Z", level="ERROR", exc="User does not have CREATE permission")])
    with pytest.raises(RuntimeError, match="CREATE permission"):
        W.watch(Fake([r]), "p", tables=["a"], out=io.StringIO(), sleep=lambda s: None)


def test_watch_stalls_when_nothing_changes():
    t = [0.0]
    r = ("RUNNING", [ev("2026-11-26T00:00:01Z", "c.s.a_cdc_flow", "RUNNING")])
    with pytest.raises(TimeoutError, match="nothing changed"):
        W.watch(Fake([r]), "p", tables=["a"], every=60, stall_s=120, out=io.StringIO(),
                sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])


def test_staging_counts_and_growth_is_progress():
    f = Fake([("RUNNING", [])], files=[("/v/x/1", 10), ("/v/x/2", 5)])
    assert W.staging(f, "/v/x") == {"files": 2, "bytes": 15}


def test_staging_listed_only_while_a_table_waits():
    calls = []
    ready = [W.ms("2026-11-26T00:00:02Z")]
    evs = [ev("2026-11-26T00:00:02Z", "extractor_c_s_a_snapshot_flow", "COMPLETED"),
           ev("2026-11-26T00:00:01Z", "c.s.a_cdc_flow", "RUNNING")]

    def do(m, path, q, body):
        calls.append(path)
        if path.endswith("/updates"):
            return {"updates": [{"state": "RUNNING"}]}
        if path.endswith("/events"):
            return {"events": evs}
        return {"spec": {"gateway_definition": {"gateway_storage_catalog": "c", "gateway_storage_schema": "s"}}}
    s = W.check(W.Rest(do), "p", tables=["a"])
    assert s.ready() and ready and not any("/fs/" in c for c in calls)


def test_a_flow_error_is_not_the_pipelines_and_a_recovered_table_is_not_failed():
    evs = [ev("2026-11-26T00:00:04Z", "c.s.a_cdc_flow", "RUNNING"),
           ev("2026-11-26T00:00:03Z", "extractor_c_s_a_snapshot_flow", "COMPLETED"),
           ev("2026-11-26T00:00:02Z", "c.s.a_cdc_flow", level="ERROR", exc="retried"),
           ev("2026-11-26T00:00:01Z", "c.s.zz_cdc_flow", level="ERROR", exc="another table")]
    state, errs = W.flows(evs, ["a"])
    s = W.Status("RUNNING", state, errs, wanted=("a",))
    assert s.own_error() is None and s.ready() and "a" not in s.failed()   # a recovered; zz isn't one of ours
    assert "c.s.zz_cdc_flow" not in s.failed()


def test_root_of_gateway_integrated_and_others():
    gw = {"gateway_definition": {"gateway_storage_catalog": "c", "gateway_storage_schema": "s"}}
    assert W.root_of(gw, "p1") == "/Volumes/c/s/__databricks_ingestion_gateway_staging_data-p1/p1"
    icdc = {"catalog": "c", "schema": "d", "ingestion_definition": {"connection_name": "x", "connector_type": "CDC"}}
    assert W.root_of(icdc, "p2") == "/Volumes/c/d/__databricks_ingestion_gateway_staging_data-p2/p2"
    icdc["ingestion_definition"]["data_staging_options"] = {"catalog_name": "k", "schema_name": "m", "volume_name": "v"}
    assert W.root_of(icdc, "p2") == "/Volumes/k/m/v/p2"
    saas = {"catalog": "c", "schema": "d", "ingestion_definition": {"connection_name": "sf"}}
    applier = {"catalog": "c", "schema": "d", "ingestion_definition": {"ingestion_gateway_id": "g"}}
    assert W.root_of(saas, "p3") is None and W.root_of(applier, "p4") is None and W.root_of({}, "p5") is None
