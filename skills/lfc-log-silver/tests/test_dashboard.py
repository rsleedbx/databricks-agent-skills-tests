"""lfc_log_silver.dashboard offline: one dashboard from the FlowThrough and routing files, the log and the routing
tables placed, the routing pages left out where there are no routing tables.

    python -m pytest skills/lfc-log-silver/tests/test_dashboard.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
for dep in ("lfc-rest", "lfc-change-source", "lfc-routing"):   # the checkout's, not an older installed copy
    sys.path.insert(0, os.path.join(HERE, "..", "..", dep, "scripts"))

from lfc_log_silver import dashboard  # noqa: E402
from lfc_rest import dashboard as rest_dashboard  # noqa: E402


def one():
    docs = []
    for f in dashboard.FILES:
        with open(f) as fh:
            docs.append(json.load(fh))
    return rest_dashboard.merged(docs)


def test_one_dashboard_has_every_page_and_each_widget_its_dataset():
    d = one()
    assert [p["name"] for p in d["pages"]] == ["flowthrough", "raw_cdc", "snapshot", "silver", "rounds", "plan",
                                               "decisions", "history", "introspection", "runs"]
    names = {x["name"] for x in d["datasets"]}
    used = {q["query"]["datasetName"] for p in d["pages"] for x in p["layout"]
            for q in x["widget"].get("queries", []) if "datasetName" in q.get("query", {})}
    assert used <= names


def test_the_rates_widgets_read_columns_their_datasets_make():
    import re
    d = one()
    sql = {x["name"]: " ".join(x.get("queryLines") or [x.get("query", "")]) for x in d["datasets"]}
    want = {"t-rounds": {"landing_rows_per_s", "landing_bytes_per_s", "silver_rows_per_s", "silver_bytes_per_s",
                         "landed_rows", "landed_bytes", "landed_seconds"},
            "t_snap": {"bytes", "seconds", "rows_per_s", "bytes_per_s"},
            "t_snap_loads": {"rows_per_s", "bytes_per_s", "sources"}}
    seen = {}
    for p in d["pages"]:
        for x in p["layout"]:
            w = x["widget"]
            if w["name"] not in want:
                continue
            for q in w.get("queries", []):
                fields = {f["name"] for f in q["query"].get("fields", [])}
                seen[w["name"]] = fields
                for f in fields:   # each field a column or an alias of its dataset's SELECT
                    assert re.search(rf"\b{re.escape(f)}\b", sql[q["query"]["datasetName"]]), (w["name"], f)
    for name, cols in want.items():
        assert cols <= seen[name], (name, cols - seen[name])
    assert "try_divide(landed_bytes, seconds)" in sql["rounds"]   # NULL, not an error, for a round with no landing


def test_a_run_without_routing_tables_gets_the_flowthrough_pages_over_its_log():
    assert dashboard.where("c-1.bronze.cdc_log") == {"cdc_log": "`c-1`.`bronze`.`cdc_log`"}   # quoted
    w = dashboard.where("`c-1`.`bronze`.`cdc_log`", "c-1.ctl")
    assert w["cdc_log"] == "`c-1`.`bronze`.`cdc_log`" and w["routing_plan"] == "`c-1`.`ctl`.`routing_plan`"
    out, gone = rest_dashboard.placed(one(), dashboard.where("`c-1`.`bronze`.`cdc_log`"),
                                      lambda t: t in ("`c-1`.`bronze`.`cdc_log`", "_flowthrough", "_log_silver"))
    assert gone == ["rounds", "plan", "decisions", "history", "introspection", "runs"]   # no _rounds: only its page
    _, gone = rest_dashboard.placed(one(), dashboard.where("`c-1`.`bronze`.`cdc_log`"),
                                    lambda t: t in ("`c-1`.`bronze`.`cdc_log`", "_flowthrough", "_log_silver", "_rounds"))
    assert "rounds" not in gone
    q = {x["name"]: " ".join(x["queryLines"]) for x in out["datasets"]}
    assert "FROM `c-1`.`bronze`.`cdc_log`" in q["cdc"] and "__TABLE_" not in "".join(q.values())
    assert "FROM `_flowthrough`" in q["tables"]   # the silver schema's own: bare


def test_each_schema_deployed_and_one_failing_left_out(monkeypatch):
    seen = []

    def deploy(api, wh, catalog, sch, log=None, routing=None):
        seen.append((wh, catalog, sch, log))
        if sch == "bad":
            raise RuntimeError("no warehouse")
        return f"https://ws/{sch}"
    monkeypatch.setattr(dashboard, "deploy", deploy)
    assert dashboard.each("api", "wh", "c", ["s1", "bad"], "`c`.`b`.`cdc_log`") == {"s1": "https://ws/s1"}
    assert seen[0] == ("wh", "c", "s1", "`c`.`b`.`cdc_log`")
    seen.clear()   # a later call: only the one missing
    assert dashboard.each("api", "wh", "c", ["s1", "bad"], have={"s1": "u"}) == {"s1": "u"}
    assert [x[2] for x in seen] == ["bad"]
    assert dashboard.where(routing="`my.cat`.ctl")["routing_plan"] == "`my.cat`.`ctl`.`routing_plan`"


def test_every_table_it_reads_is_described_by_its_owner():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-source-catalog", "scripts"))
    seen = []

    def sql(q):   # no table has a comment yet; _flowthrough has no routes (no silver table to comment)
        seen.append(q)
        if q.startswith("SELECT name, route FROM"):
            return type("R", (), {"collect": lambda self: []})()
        rows = [("destination", "string", None), ("route", "string", None), ("target", "string", None),
                ("tbl", "string", None), ("", "", ""), ("# Detailed Table Information", "", ""), ("Type", "MANAGED", "")]
        return type("R", (), {"collect": lambda self: rows})()
    done = dashboard.commented(type("S", (), {"sql": staticmethod(sql)})(), "c-1", "silver", "c-1.bronze.cdc_log",
                               "c-1.ctl")
    told = {q.split()[2] for q in done if q.startswith("ALTER TABLE")}
    assert {"`c-1`.`bronze`.`cdc_log`", "`c-1`.`silver`._log_silver", "`c-1`.`silver`._flowthrough",
            "`c-1`.`ctl`.`snapshot_runs`", "`c-1`.`ctl`.`routing_plan`"} <= told | {
        q.split()[2] for q in seen if q.startswith("ALTER TABLE `c-1`.`silver`._log_silver")}


def test_deployed_reads_this_catalogs_schemas_from_the_folder():
    from lfc_rest import Rest
    objs = [{"path": "/Users/me/flowthrough/FlowThrough c.s1.lvdash.json", "object_type": "DASHBOARD", "resource_id": "d1"},
            {"path": "/Users/me/flowthrough/FlowThrough c.x.s2.lvdash.json", "object_type": "DASHBOARD", "resource_id": "d2"},
            {"path": "/Users/me/flowthrough/FlowThrough cc.s3.lvdash.json", "object_type": "DASHBOARD", "resource_id": "d3"},
            {"path": "/Users/me/flowthrough/notes", "object_type": "NOTEBOOK"}]
    api = Rest(lambda m, p, q, b: {"objects": objs} if q == {"path": "/Users/me/flowthrough"} else {})
    assert dashboard.deployed(api, "c", "me") == {"s1": "d1"}


STATE_COLS = {"_rounds": list(dashboard.ROUNDS), "_flowthrough": ["name", "route"], "_log_silver": ["target", "tbl"]}


class _Session:
    """A warehouse with two silver schemas holding the state tables, each column commented; records each statement."""

    def __init__(self, missing=()):
        self.seen, self.missing = [], set(missing)

    def sql(self, q):
        self.seen.append(q)
        if q.startswith("SHOW TABLES IN"):
            s = q.split("`")[3]
            rows = [("x", t) for t in STATE_COLS if (s, t) not in self.missing] + [("x", "cdc_log"), ("x", "trade")]
        elif q.startswith("DESCRIBE"):
            t = q.split("`")[-2]
            rows = [(c, "string", f"what {c} is") for c in STATE_COLS[t]] + [
                ("", "", ""), ("# Detailed Table Information", "", ""), ("Type", "MANAGED", ""),
                ("Comment", f"the {t} table", "")]
        else:
            rows = []
        return type("R", (), {"collect": lambda self: rows})()


def test_an_n_to_1_runs_state_is_one_view_a_table_over_every_source():
    s = _Session()
    made = dashboard.state_views(s, "c", "run", ["run_silver1", "run_silver2"])
    views = {q.split("`")[5]: q for q in made}
    assert set(views) == {"_flowthrough", "_log_silver", "_rounds"}   # the change log is shared, not unioned
    ft = views["_flowthrough"]
    assert ft.startswith("CREATE OR REPLACE VIEW `c`.`run`.`_flowthrough` (`name` COMMENT 'what name is', ")
    assert ("SELECT * FROM `c`.`run_silver1`.`_flowthrough` UNION ALL SELECT * FROM `c`.`run_silver2`.`_flowthrough`"
            in ft)
    assert "COMMENT 'the _flowthrough table (n:1: every source''s rows, from 2 silver schemas" in ft
    r = views["_rounds"]   # one row a round: first start to last end, the methods summed
    assert "GROUP BY r.round" in r and "MAX(unix_micros(r.started_at) / 1e6 + r.seconds)" in r
    assert "explode(from_json(methods, 'map<string,struct<tables:int,done:int,seconds:double>>'))" in r


def test_a_table_one_source_lacks_is_left_out():
    s = _Session(missing={("run_silver2", "_rounds")})
    made = dashboard.state_views(s, "c", "run", ["run_silver1", "run_silver2"])
    assert not [q for q in made if "`_rounds`" in q.split(" AS ")[0]]


def test_over_deploys_one_on_the_n_to_1_schema(monkeypatch):
    seen = {}
    monkeypatch.setattr(dashboard, "commented", lambda *a, **k: [])
    monkeypatch.setattr(dashboard, "state_views", lambda session, c, into, schemas: seen.update(views=(into, schemas)))
    from lfc_change_source import engine
    monkeypatch.setattr(engine, "Warehouse", lambda wh, api: object())
    _, d = dashboard._rest()
    monkeypatch.setattr(d, "deploy", lambda api, wh, c, sch, files, **k: seen.update(deploy=(c, sch)) or f"https://ws/{sch}")
    url = dashboard.over("api", "wh", "c", "run", ["run_silver1", "run_silver2"], "`c`.`run`.`cdc_log`")
    assert url == "https://ws/run"
    assert seen["views"] == ("run", ["run_silver1", "run_silver2"])
    assert seen["deploy"] == ("c", "run")


class _Empty:
    """A warehouse with nothing in the schema yet; records each statement."""

    def __init__(self):
        self.seen = []

    def sql(self, q):
        self.seen.append(q)
        return type("R", (), {"collect": lambda self: []})()


def test_its_state_tables_are_made_empty_so_every_page_is_there_from_the_start():
    from lfc_log_silver import flowthrough, silver
    s = _Empty()
    dashboard.ensure_tables(s, "`c`.`run`")
    made = [q for q in s.seen if q.startswith("CREATE TABLE IF NOT EXISTS")]
    assert [q.split()[5] for q in made] == ["`c`.`run`._flowthrough", "`c`.`run`._log_silver", "`c`.`run`._rounds"]
    assert any(q.startswith("DESCRIBE TABLE EXTENDED `c`.`run`._rounds") for q in s.seen)   # an older one: migrated
    for comment in (flowthrough.STATE_COMMENT, silver.STATE_COMMENT, flowthrough.ROUNDS_COMMENT):
        assert "Empty until" in comment   # what Genie says when a page has no rows yet


def test_deploy_makes_the_tables_before_it_looks_for_them(monkeypatch):
    order = []
    monkeypatch.setattr(dashboard, "ensure_tables", lambda session, schema: order.append(("tables", schema)))
    monkeypatch.setattr(dashboard, "commented", lambda *a, **k: order.append(("comments",)) or [])
    from lfc_change_source import engine
    monkeypatch.setattr(engine, "Warehouse", lambda wh, api: object())
    _, d = dashboard._rest()
    monkeypatch.setattr(d, "deploy", lambda api, wh, c, sch, files, **k: order.append(("deploy", sch)) or "https://ws/x")
    assert dashboard.deploy("api", "wh", "c", "run") == "https://ws/x"
    assert order == [("tables", "`c`.`run`"), ("comments",), ("deploy", "run")]

    def fails(session, schema):
        raise RuntimeError("PERMISSION_DENIED")
    monkeypatch.setattr(dashboard, "ensure_tables", fails)
    order.clear()   # a table that can't be made: deployed anyway, its page left out as before
    assert dashboard.deploy("api", "wh", "c", "run") == "https://ws/x"
    assert order[-1] == ("deploy", "run")
