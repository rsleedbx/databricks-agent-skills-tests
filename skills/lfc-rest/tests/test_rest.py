"""lfc_rest offline: query args without None, paging, the Files API path, poll_until."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_rest import Rest, dropped, not_found, retry_dropped, target_catalog


def test_get_drops_none_and_pages_follow_the_token():
    calls = []

    def do(m, p, q, b):
        calls.append((m, p, q))
        return {"items": [1, 2], "next_page_token": "t"} if not (q or {}).get("page_token") else {"items": [3]}
    api = Rest(do)
    assert list(api.pages("/x", "items", max_results=2)) == [1, 2, 3]
    assert calls[0] == ("GET", "/x", {"max_results": 2}) and calls[1][2] == {"max_results": 2, "page_token": "t"}
    assert list(api.pages("/x", "items", limit=1)) == [1]


def test_ls_quotes_the_path():
    seen = []
    list(
        Rest(lambda m, p, q, b: seen.append(p) or {"contents": []}).ls("/Volumes/c/s/v/a b"))
    assert seen == ["/api/2.0/fs/directories/Volumes/c/s/v/a%20b"]


def test_rm_tree_files_then_directories_deepest_first():
    tree = {"/V/a": [{"path": "/V/a/f1", "is_directory": False}, {"path": "/V/a/b", "is_directory": True}],
            "/V/a/b": [{"path": "/V/a/b/f2", "is_directory": False}]}
    done = []

    def do(m, p, q, b, **kw):
        kind, path = p[len("/api/2.0/fs/"):].split("/", 1)
        path = "/" + path
        if m == "GET":
            if path not in tree:
                raise RuntimeError("404 NOT_FOUND")
            return {"contents": tree[path]}
        done.append((m, kind, path))
        return {}
    api = Rest(do)
    assert api.rm_tree("/V/a") == 2
    assert done == [("DELETE", "files", "/V/a/f1"), ("DELETE", "files", "/V/a/b/f2"),
                    ("DELETE", "directories", "/V/a/b"), ("DELETE", "directories", "/V/a")]
    assert api.rm_tree("/V/gone") == 0



def test_files_at_any_depth_and_none_when_missing():
    tree = {"/V": [{"path": "/V/t/", "is_directory": True}, {"path": "/V/_s.yaml", "is_directory": False}],
            "/V/t": [{"path": "/V/t/p", "is_directory": True}], "/V/t/p": [{"path": "/V/t/p/a.parquet"}]}

    def do(m, p, q, b, **kw):
        path = p[len("/api/2.0/fs/directories"):]
        if path not in tree:
            raise RuntimeError("404 NOT_FOUND")
        return {"contents": tree[path]}
    assert [e["path"] for e in Rest(do).files("/V")] == ["/V/t/p/a.parquet", "/V/_s.yaml"]
    assert list(Rest(do).files("/gone")) == []
    tree["/V/t"] = [{"path": "/V/t/q", "is_directory": True}]   # listed, then gone: the listing would be short
    with pytest.raises(RuntimeError):
        list(Rest(do).files("/V"))


def test_poll_until():
    t, n = [0.0], iter([1, 2, 3])
    assert Rest.poll_until(lambda: next(n), lambda r: r == 2, sleep=lambda s: None) == 2
    with pytest.raises(TimeoutError):
        Rest.poll_until(lambda: 0, lambda r: False, every=10, timeout=20,
                        sleep=lambda s: t.__setitem__(0, t[0] + s), clock=lambda: t[0])


def test_not_found():
    assert not_found(Exception("RESOURCE_DOES_NOT_EXIST: x")) and not not_found(Exception("PERMISSION_DENIED"))


def test_a_retry_timeout_raises_the_apis_own_error():
    def do(m, p, q, b):
        try:
            raise ValueError("BadRequest: no associated worker environments")
        except ValueError as e:
            raise TimeoutError("Timed out after 0:00:05") from e
    with pytest.raises(ValueError, match="worker environments"):
        Rest(do).get("/api/2.0/clusters/list-zones")


def test_files_bytes_through_raw_and_data():
    import io
    seen = []

    def do(m, p, q, b, **kw):
        seen.append((m, p, q, kw.get("data"), kw.get("raw")))
        return {"contents": io.BytesIO(b"abc")} if m == "GET" else {}
    api = Rest(do)
    assert api.download("/Volumes/c/s/v/f.json") == b"abc"
    api.upload("/Volumes/c/s/v/f.json", b"x")
    assert seen[0] == ("GET", "/api/2.0/fs/files/Volumes/c/s/v/f.json", None, None, True)
    assert seen[1][:4] == ("PUT", "/api/2.0/fs/files/Volumes/c/s/v/f.json", {"overwrite": "true"}, b"x")


def test_target_catalog_from_the_workspace_default():
    api = lambda d: Rest(lambda m, p, q, b: {"namespace": {"value": d}} if d else {})  # noqa: E731
    assert target_catalog(api("ws_cat")) == "ws_cat" and target_catalog(api("ws_cat"), "mine") == "mine"
    for bad in ("system", ""):
        with pytest.raises(ValueError):
            target_catalog(api(bad))


def test_a_dropped_connection_is_retried_on_get_not_on_post():
    calls = []

    def do(m, p, q, b):
        calls.append(m)
        if len(calls) < 3:
            raise ConnectionError("Remote end closed connection without response")
        return {"ok": 1}

    api = Rest(do)
    api._sleep = lambda s: None
    assert api.get("/api/2.0/pipelines/x") == {"ok": 1} and calls == ["GET"] * 3
    calls.clear()
    with pytest.raises(ConnectionError):
        api.post("/api/2.0/pipelines", {})
    assert calls == ["POST"]


def test_an_api_error_is_not_retried_and_retries_stop():
    class DatabricksError(OSError):
        pass

    class RequestsConnectionError(OSError):
        pass
    RequestsConnectionError.__name__ = "ConnectionError"
    calls = []

    def do(m, p, q, b):
        calls.append(m)
        raise err

    api = Rest(do)
    api._sleep = lambda s: None
    err = DatabricksError("RESOURCE_DOES_NOT_EXIST")
    with pytest.raises(DatabricksError):
        api.get("/x")
    assert len(calls) == 1
    calls.clear()
    err = RequestsConnectionError("aborted")
    with pytest.raises(OSError):
        api.get("/x")
    assert len(calls) == len(Rest.CONNECTION_WAITS) + 1


def _doc(datasets, pages):
    """A dashboard: datasets {name: query}, pages {name: [dataset names its widgets query]}."""
    return {"datasets": [{"name": n, "queryLines": [q]} for n, q in datasets.items()],
            "pages": [{"name": p, "layout": [{"widget": {"name": f"{p}-w{i}", "queries": [{"query": {"datasetName": d}}]}}
                                             for i, d in enumerate(ds)]} for p, ds in pages.items()]}


def test_dashboards_merged_in_order_and_a_name_in_two_refused():
    from lfc_rest import dashboard
    a, b = _doc({"x": "SELECT 1 FROM __TABLE_t__"}, {"p": ["x"]}), _doc({"y": "SELECT 1 FROM __TABLE_u__"}, {"q": ["y"]})
    m = dashboard.merged([{**a, "uiSettings": {"k": 1}}, b])
    assert [d["name"] for d in m["datasets"]] == ["x", "y"] and [p["name"] for p in m["pages"]] == ["p", "q"]
    assert m["uiSettings"] == {"k": 1}
    with pytest.raises(ValueError, match="pages"):
        dashboard.merged([a, _doc({"z": "SELECT 1"}, {"p": ["z"]})])
    c = _doc({"z": "SELECT 1"}, {"r": ["z"]})
    c["pages"][0]["layout"][0]["widget"]["name"] = "p-w0"   # a's page p's widget
    with pytest.raises(ValueError, match="widgets"):
        dashboard.merged([a, c])


def test_tables_placed_and_a_page_without_its_table_left_out():
    from lfc_rest import dashboard
    doc = _doc({"cdc": "SELECT * FROM __TABLE_cdc_log__ WHERE x IN (SELECT y FROM __TABLE_cdc_log__)",
                "rows": "SELECT * FROM IDENTIFIER(:t) -- FROM a comment", "plan": "SELECT * FROM __TABLE_routing_plan__"},
               {"flow": ["cdc", "rows"], "plan": ["plan"]})
    assert [dashboard.reads(d) for d in doc["datasets"]] == [{"cdc_log"}, set(), {"routing_plan"}]
    asked = []
    out, gone = dashboard.placed(doc, {"cdc_log": "`c`.`b`.`cdc_log`"}, lambda t: asked.append(t) or t != "routing_plan")
    assert gone == ["plan"] and [p["name"] for p in out["pages"]] == ["flow"]
    assert [d["name"] for d in out["datasets"]] == ["cdc", "rows"]
    assert out["datasets"][0]["queryLines"] == ["SELECT * FROM `c`.`b`.`cdc_log` WHERE x IN (SELECT y FROM `c`.`b`.`cdc_log`)"]
    assert asked == ["`c`.`b`.`cdc_log`", "routing_plan"]   # each table asked once, by where it is
    split = {"name": "s", "queryLines": ["SELECT * FROM", " __TABLE_t__"]}   # lines kept, a bare name quoted
    assert dashboard.placed({"datasets": [split], "pages": []}, None, lambda t: True)[0]["datasets"][0]["queryLines"] \
        == ["SELECT * FROM", " `t`"]
    across = {"name": "a", "queryLines": ["SELECT * FROM __TABLE_", "t__"]}   # a marker split: one line
    assert dashboard.placed({"datasets": [across], "pages": []}, None, lambda t: True)[0]["datasets"][0]["queryLines"] \
        == ["SELECT * FROM `t`"]
    assert dashboard.parts("`a.b`.c.`d``e`") == ["a.b", "c", "d`e"]
    assert dashboard.quoted("`a.b`.c.`d``e`") == "`a.b`.`c`.`d``e`"
    assert dashboard.reads({"queryLines": ["FROM __TABLE__log_silver__ JOIN __TABLE_t___x"]}) == {"_log_silver", "t"}


def test_a_page_linking_to_one_left_out_goes_too():
    from lfc_rest import dashboard
    doc = _doc({"a": "SELECT 1 FROM __TABLE_gone__", "b": "SELECT concat('h/published/pages/pa?o=1') FROM __TABLE_t__",
                "c": "SELECT 1 FROM __TABLE_t__"}, {"pa": ["a"], "pb": ["b"], "pc": ["c"]})
    out, left = dashboard.placed(doc, None, lambda t: t == "t")
    assert left == ["pa", "pb"] and [p["name"] for p in out["pages"]] == ["pc"]


def test_dashboard_deployed_by_rest_created_then_its_own_id_filled_in(tmp_path):
    from lfc_rest import dashboard
    f = tmp_path / "d.lvdash.json"
    f.write_text(__import__("json").dumps(_doc({"x": "SELECT '__HOST__/__DASHBOARD__?o=__WSID__' FROM __TABLE_t__",
                                                "y": "SELECT 1 FROM __TABLE_gone__"}, {"p": ["x"], "q": ["y"]})))
    calls = []

    def do(m, p, q, b):
        calls.append((m, p, q, b))
        if p.endswith("current-metastore-assignment"):
            return {"workspace_id": 42}
        if p.endswith("/Me"):
            return {"userName": "me@x"}
        if p.endswith("/exists"):
            return {"table_exists": "/c.s.t/" in p}
        if p == "/api/2.0/lakeview/dashboards" and m == "GET":
            return {"dashboards": []}
        return {"dashboard_id": "d1"}
    url = dashboard.deploy(Rest(do, host="https://ws"), "wh", "c", "s", str(f), "T")
    assert url == "https://ws/dashboardsv3/d1/published?o=42"
    post, patch = [c for c in calls if c[1] == "/api/2.0/lakeview/dashboards" and c[0] == "POST"], \
        [c for c in calls if c[0] == "PATCH"]
    assert post[0][3]["parent_path"] == "/Workspace/Users/me@x/dashboards" and post[0][2]["dataset_schema"] == "s"
    body = __import__("json").loads(patch[0][3]["serialized_dashboard"])
    assert [p["name"] for p in body["pages"]] == ["p"]   # q reads a table that isn't there
    assert body["datasets"][0]["queryLines"] == ["SELECT 'https://ws/d1?o=42' FROM `t`"]
    assert calls[-1][:2] == ("POST", "/api/2.0/lakeview/dashboards/d1/published")
    f.write_text(__import__("json").dumps(_doc({"y": "SELECT 1 FROM __TABLE_gone__"}, {"q": ["y"]})))
    with pytest.raises(RuntimeError, match="no page has its tables"):   # not counted as deployed: tried again
        dashboard.deploy(Rest(do, host="https://ws"), "wh", "c", "s", str(f), "T")
    f.write_text(__import__("json").dumps(_doc({"x": "SELECT 1 FROM __TABLE_t__"}, {"p": ["x"]})))
    calls.clear()

    def no_publish(m, p, q, b):
        if p.endswith("/published"):
            raise RuntimeError("warehouse gone")
        return do(m, p, q, b)
    with pytest.raises(RuntimeError, match="warehouse gone"):   # made here, not finished: trashed
        dashboard.deploy(Rest(no_publish, host="https://ws"), "wh", "c", "s", str(f), "T")
    assert calls[-1][:2] == ("DELETE", "/api/2.0/lakeview/dashboards/d1")


def test_table_exists_false_when_its_schema_is_missing():
    from lfc_rest import uc

    class NotFound(Exception):
        error_code = "SCHEMA_DOES_NOT_EXIST"

    def do(m, p, q, b):
        raise NotFound("Schema 'c.s' does not exist")
    assert uc.table_exists(Rest(do), "c.s.t") is False


def test_a_dropped_connection_by_its_text_only_when_asked():   # a SQL session's error comes as text, not an OSError
    text = RuntimeError("[WORKER] Remote end closed: RemoteDisconnected('Connection aborted.')")
    assert not dropped(text) and dropped(text, text=True)
    assert not dropped(RuntimeError("PERMISSION_DENIED: no SELECT"), text=True)
    assert dropped(ConnectionError("reset"))
    named = type("ConnectionError", (Exception,), {})("a library's own class, not a socket error")
    assert dropped(named)   # by class name, as the upload's and the copy's retries always had it


def test_retry_dropped_waits_in_order_then_raises_the_last_error():
    calls, sleeps = [], []

    def fn():
        calls.append(1)
        raise ConnectionError("Connection reset by peer")
    with pytest.raises(ConnectionError):
        retry_dropped(fn, [2, 4, 6], sleep=sleeps.append)
    assert len(calls) == 4 and sleeps == [2, 4, 6]


def test_retry_dropped_returns_the_first_good_answer_and_an_api_answer_is_raised_at_once():
    left, sleeps = [2], []

    def flaky():
        if left[0]:
            left[0] -= 1
            raise ConnectionError("reset")
        return {"ok": 1}
    assert retry_dropped(flaky, [1, 1], sleep=sleeps.append) == {"ok": 1} and sleeps == [1, 1]
    calls = []

    def api():
        calls.append(1)
        raise RuntimeError("NOT_FOUND")
    with pytest.raises(RuntimeError):
        retry_dropped(api, [1, 1], sleep=sleeps.append)
    assert calls == [1]


def test_retry_dropped_by_text_when_asked():
    calls = []

    def fn():
        calls.append(1)
        if len(calls) < 2:
            raise RuntimeError("Max retries exceeded with url: /x")
        return "done"
    assert retry_dropped(fn, [0], sleep=lambda s: None, text=True) == "done" and len(calls) == 2
    with pytest.raises(RuntimeError):
        retry_dropped(lambda: (_ for _ in ()).throw(RuntimeError("Max retries exceeded")), [0], sleep=lambda s: None)


def test_rest_retries_only_an_os_error_that_is_not_a_timeout():   # Rest.call's rule, through retry_dropped's only
    class Timed(TimeoutError, ConnectionError):
        pass
    rule = lambda e: isinstance(e, OSError) and not isinstance(e, TimeoutError)
    named = type("ConnectionError", (Exception,), {})
    for err in (Timed("timed out, reset"), named("a library's own class")):
        calls = []

        def fn(err=err, calls=calls):
            calls.append(1)
            raise err
        with pytest.raises((Timed, named)):
            retry_dropped(fn, [1, 1], sleep=lambda s: None, only=rule)
        assert len(calls) == 1
