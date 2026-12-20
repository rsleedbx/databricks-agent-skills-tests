"""live_upkeep_group.py: flowthrough.upkeep over table groups (two members, my1 and my2, each its own snapshot table),
`to` member positions: my1 at its newest event, my2 halfway. `hot` (few keys changed many times) is compacted: each
member's events up to its own position keep one a key, my2's later ones all stay, and its rows built again from the
compacted log are the same. `churn` (most keys changed once) is checkpointed: a DEEP CLONE into <into>.churn__ck,
each member's log trimmed up to its own position (my2's later events stay), its rows the same, and built again from
the checkpoint the same. Not an offline test.

    PROFILE=<p> WAREHOUSE=<id> CATALOG=<c> [SCHEMA=<scratch>] python3 -I live_upkeep_group.py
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
from lfc_change_source.group_log import GroupLog  # noqa: E402
from lfc_log_silver import flowthrough  # noqa: E402
from lfc_routing import routing  # noqa: E402

api = Rest.connect(os.environ["PROFILE"])
CAT, SCH = target_catalog(api, os.environ.get("CATALOG")), os.environ.get("SCHEMA", "lfc_log_silver_upkeep_group")
S = f"`{CAT}`.`{SCH}`"
wh = Warehouse(os.environ["WAREHOUSE"], api)
q = lambda s: wh.sql(s).collect()  # noqa: E731
LOG, ROWS, HOT, EACH, CHURN = f"{S}.cdc_log", 10_000, 500, 20, 6_000
MEMBERS, NAMES = ("my1", "my2"), ("hot", "churn")
q(f"DROP SCHEMA IF EXISTS {S} CASCADE")
q(f"CREATE SCHEMA {S}")
q(f"CREATE TABLE {LOG} (destination STRING, operation STRING, key VARIANT, value VARIANT)")
for m in MEMBERS:
    for n in NAMES:
        q(f"CREATE TABLE {S}.snap_{m}_{n} AS SELECT id, concat('{m}', id) AS name FROM range({ROWS})")


def events(dest: str, idx: str, name: str, seq: str, n: int) -> None:
    q(f"INSERT INTO {LOG} SELECT '{dest}', 'update', to_variant_object(named_struct('id', {idx})), "
      f"to_variant_object(named_struct('after', named_struct('id', {idx}, 'name', {name}), 'ts_ns', {seq})) "
      f"FROM range({n})")


for m in MEMBERS:
    events(f"{m}.s.hot", f"id % {HOT}", f"concat('{m}h', id)", "100 + id", HOT * EACH)   # each hot key EACH times
    events(f"{m}.s.churn", "id", f"concat('{m}c', id)", "100 + id", CHURN)             # most churn keys once
mk = lambda m, n: CdcLog(m, LOG, n, f"{m}.s.{n}", ["id"], {"id": "BIGINT", "name": "STRING"}, seq="ts_ns")  # noqa: E731
sources = {n: GroupLog.of({m: mk(m, n) for m in MEMBERS}) for n in NAMES}
extra = {n: {"snapshot_table": {m: f"{S}.snap_{m}_{n}" for m in MEMBERS},
             "position": {m: Position("ts_ns", "50") for m in MEMBERS}} for n in NAMES}
policy = routing.Policy(shared_log=LOG, silver_chosen={n: "merge_changed" for n in NAMES}, upkeep_min_events=1_000)
to = {"my1": Position("ts_ns", "1000000"), "my2": Position("ts_ns", str(100 + HOT * EACH // 2))}   # my2 halfway
flowthrough.step(wh, S, sources, to, policy, extra=extra)
fp = lambda t: tuple(q(f"SELECT count(*), coalesce(sum(hash(`_source`, id, name)), 0) FROM {t}")[0])  # noqa: E731


def logn(n: str, m: str, after: str | None = None) -> int:
    cut = f" AND value:ts_ns::BIGINT > {after}" if after else ""
    return int(q(f"SELECT count(*) FROM {LOG} WHERE destination = '{m}.s.{n}'{cut}")[0][0])


before = {n: fp(f"{S}.`{n}`") for n in NAMES}
later = {n: logn(n, "my2", to["my2"].value) for n in NAMES}   # my2's events past its position: they stay
got = flowthrough.upkeep(wh, S, sources, policy, to, S, threads=4, extra=extra)
print("due:", {k: got[k] for k in ("compact", "checkpoint", "skipped")}, "compacted:", got["compacted"],
      "checkpointed:", got["checkpointed"])
ok = sorted(got["compact"]) == ["hot"] and sorted(got["checkpoint"]) == ["churn"] and not got["skipped"]
checks = {"hot my1 log one event a key": logn("hot", "my1") == HOT,
          "hot my2 one event a key up to its position, the later ones all": logn("hot", "my2") == HOT + later["hot"],
          "churn my1 log trimmed": logn("churn", "my1") == 0,
          "churn my2 trimmed up to its position only": logn("churn", "my2") == later["churn"] > 0,
          "churn rows unchanged": fp(f"{S}.`churn`") == before["churn"],
          "churn checkpoint = its table": fp(f"{S}.churn__ck") == before["churn"]}
flowthrough.rebuild(wh, S, sources, list(NAMES), to, extra=extra)   # from the compacted log and the checkpoint
checks["hot built again from the compacted log the same"] = fp(f"{S}.`hot`") == before["hot"]
checks["churn built again from its checkpoint the same"] = fp(f"{S}.`churn`") == before["churn"]
for k, v in checks.items():
    print(k, "ok" if v else "MISMATCH")
ok &= all(checks.values())
print("ALL OK" if ok else "MISMATCH")
sys.exit(0 if ok else 1)
