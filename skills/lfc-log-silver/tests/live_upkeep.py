"""live_upkeep.py: flowthrough.upkeep after a round. `hot` (a view, few keys changed many times) is compacted: its log
keeps one event a key and its view's rows stay the same; `churn` (a MERGE table, most keys changed once) is
checkpointed: a DEEP CLONE into <into>.churn__ck, its log trimmed, its rows the same; a second checkpoint clones into
the same table again. Not an offline test.

    PROFILE=<p> WAREHOUSE=<id> CATALOG=<c> [SCHEMA=<scratch>] python3 -I live_upkeep.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-log-silver", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_change_source._rest import Rest, target_catalog  # noqa: E402
from lfc_change_source.cdc_log import CdcLog  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_log_silver import flowthrough  # noqa: E402
from lfc_routing import routing  # noqa: E402

api = Rest.connect(os.environ["PROFILE"])
CAT, SCH = target_catalog(api, os.environ.get("CATALOG")), os.environ.get("SCHEMA", "lfc_log_silver_upkeep")
S = f"`{CAT}`.`{SCH}`"
wh = Warehouse(os.environ["WAREHOUSE"], api)
q = lambda s: wh.sql(s).collect()  # noqa: E731
LOG, ROWS, HOT, EACH, CHURN = f"{S}.cdc_log", 10_000, 500, 20, 6_000
q(f"DROP SCHEMA IF EXISTS {S} CASCADE")
q(f"CREATE SCHEMA {S}")
q(f"CREATE TABLE {LOG} (destination STRING, operation STRING, key VARIANT, value VARIANT)")
for n in ("hot", "churn"):
    q(f"CREATE TABLE {S}.snap_{n} AS SELECT id, concat('s', id) AS name FROM range({ROWS})")


def events(dest: str, idx: str, name: str, seq: str, n: int) -> None:
    q(f"INSERT INTO {LOG} SELECT '{dest}', 'update', to_variant_object(named_struct('id', {idx})), "
      f"to_variant_object(named_struct('after', named_struct('id', {idx}, 'name', {name}), 'ts_ns', {seq})) "
      f"FROM range({n})")


events("my1.s.hot", f"id % {HOT}", "concat('h', id)", "100 + id", HOT * EACH)      # each hot key EACH times
events("my1.s.churn", "id", "concat('c', id)", "100 + id", CHURN)                  # most churn keys once
mk = lambda n: CdcLog("my1", LOG, n, f"my1.s.{n}", ["id"], {"id": "BIGINT", "name": "STRING"}, seq="ts_ns")  # noqa: E731
sources = {n: mk(n) for n in ("hot", "churn")}
extra = {n: {"snapshot_table": f"{S}.snap_{n}", "position": Position("ts_ns", "50")} for n in sources}
policy = routing.Policy(shared_log=LOG, silver_chosen={"hot": "view", "churn": "merge_changed"}, upkeep_min_events=1_000)
to = Position("ts_ns", "1000000")
flowthrough.observe(wh, S, sources, policy, ready={n: f"{S}.snap_{n}" for n in sources})
flowthrough.step(wh, S, sources, to, policy, extra=extra)
fp = lambda t: tuple(q(f"SELECT count(*), coalesce(sum(hash(*)), 0) FROM {t}")[0])  # noqa: E731
logn = lambda d: q(f"SELECT count(*) FROM {LOG} WHERE destination = 'my1.s.{d}'")[0][0]  # noqa: E731
before = {n: fp(f"{S}.`{n}`") for n in sources}
got = flowthrough.upkeep(wh, S, sources, policy, to, S, threads=4)
print("due:", {k: got[k] for k in ("compact", "checkpoint")}, "compacted:", got["compacted"],
      "checkpointed:", got["checkpointed"])
ok = sorted(got["compact"]) == ["hot"] and sorted(got["checkpoint"]) == ["churn"]
after = {n: fp(f"{S}.`{n}`") for n in sources}
checks = {"hot rows unchanged": before["hot"] == after["hot"],
          "hot log one event a key": logn("hot") == HOT,
          "churn rows unchanged": before["churn"] == after["churn"],
          "churn log trimmed": logn("churn") == 0,
          "churn checkpoint = its table": fp(f"{S}.churn__ck") == after["churn"]}
events("my1.s.churn", "id + 8000", "concat('d', id)", "2000000 + id", 500)        # later changes, then a second one
to2 = Position("ts_ns", "3000000")
flowthrough.step(wh, S, sources, to2, policy, extra=extra)
flowthrough.checkpoint(wh, S, sources, to2, S, names=["churn"])
hist = q(f"DESCRIBE HISTORY {S}.churn__ck LIMIT 1")[0].asDict()
checks["second checkpoint clones into the same table"] = (fp(f"{S}.churn__ck") == fp(f"{S}.`churn`")
                                                          and hist["operation"] in ("CLONE", "CREATE OR REPLACE TABLE"))
print("second clone:", hist["operation"], hist.get("operationMetrics"))
for k, v in checks.items():
    print(k, "ok" if v else "MISMATCH")
ok &= all(checks.values())
print("ALL OK" if ok else "MISMATCH")
sys.exit(0 if ok else 1)
