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

    def sql(q):   # no table has a comment yet
        seen.append(q)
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
