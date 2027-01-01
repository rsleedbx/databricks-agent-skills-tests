"""modes: zerobus_debezium.vm's runs besides rounds 1 to 5:

- --rounds 0: no changes. After the snapshot, silver's first round; every silver table at once (every_table: its
  columns, and each source's rows at T); a second round with nothing new (what a round costs once the tables exist);
  then whether each producer still streams (producers). With --phase 1, the producers only, a minute after they start.
- --phase 0 sets up the source only: with --source-master, its master built (or found), nothing in the workspace.
- --phase 1 stops after bronze (round 1's changes in the log; no snapshot), --phase 2 after silver (rounds 1 and 2, no
  gold); --phase 3, the default, is the whole run. --rounds 0 is --phase 2 at most.
- --mix N: N tables from copies of the TPC models (mix-models.py), the model mix<N> (mix_model).
- --round-hook module:function | <command>: what vm.main's round_hook is called with after rounds 1 to 3 (hook_of): a
  function (round, catalog, run schema), or a shell command run with ROUND, CATALOG and SCHEMA set, as the shell's
  ROUND_HOOK.

    from zerobus_debezium import modes
    fn = modes.hook_of("lfc_fanin.hooks:round")      # or "python3 my-check.py"
    path = modes.mix_model(100, "/tmp/w")            # the canonical schema.yaml of 100 tables
"""
from __future__ import annotations

import importlib
import os
import re
import subprocess
import sys
import time

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SCHEMAS = os.path.join(SCRIPTS, "..", "..", "lfc-source-statschema", "schemas")
NO_BOOLEAN = ("oracle", "db2")   # Debezium captures no change of a table with a BOOLEAN column on either
BATCH = 200   # tables a row-count query (UNION ALL)


def hook_of(spec: str | None):
    """The round hook --round-hook names: module:function imported (the scripts' folders on PYTHONPATH), else a shell
    command, run with ROUND, CATALOG and SCHEMA in its environment, its exit status what it returns. None: no hook."""
    if not spec:
        return None
    m = re.fullmatch(r"([A-Za-z_][\w.]*):([A-Za-z_]\w*)", spec)
    if m:
        fn = getattr(importlib.import_module(m[1]), m[2], None)
        if not callable(fn):
            raise ValueError(f"--round-hook {spec}: {m[1]} has no function {m[2]}")
        return fn

    def command(rnd: int, catalog: str, schema: str) -> str:
        p = subprocess.run(["bash", "-c", spec], check=False, capture_output=True, text=True,
                           env={**os.environ, "ROUND": str(rnd), "CATALOG": catalog, "SCHEMA": schema})
        tail = (p.stdout + p.stderr).strip().splitlines()[-1:] or [""]
        return f"exit {p.returncode}: {tail[0][:200]}"
    command.__name__ = "ROUND_HOOK"
    return command


def app_placeholder(work: str) -> str:
    """The model before a --app source makes it: no tables (vm_app.collect writes the real one)."""
    path = os.path.join(work, "app-model.yaml")
    with open(path, "w") as f:
        f.write("tables: []\n")
    return path


def mix_model(n: int, work: str, schemas: str = SCHEMAS) -> str:
    """mix-models.py's N tables as <work>/mix<N>.yaml."""
    out = os.path.join(work, f"mix{n}.yaml")
    p = subprocess.run([sys.executable, "-I", os.path.join(SCRIPTS, "mix-models.py"), "--tables", str(n),
                        "--schemas", schemas], check=False, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f"mix-models.py: {p.stderr.strip()[-300:]}")
    with open(out, "w") as f:
        f.write(p.stdout)
    return out


def no_boolean(model_yaml: str, out: str) -> tuple[str, int]:
    """Oracle's and Db2's copy of the model: each boolean column a 0/1 SMALLINT (Oracle 23's BOOLEAN isn't supported
    by its connector; Db2's SQL Replication can't capture one; either says nothing, the table just never changes in
    bronze). (the model to use, how many columns changed); the model itself when none is boolean."""
    with open(model_yaml) as f:
        m = yaml.safe_load(f)
    k = 0
    for t in m["tables"]:
        for c in t["columns"]:
            if str(c.get("type", "")).lower() in ("boolean", "bool"):
                c.update(type="smallint", generation={"values": [0, 1]})
                k += 1
    if not k:
        return model_yaml, 0
    with open(out, "w") as f:
        yaml.safe_dump(m, f, sort_keys=False)
    return out, k


def steps(s) -> dict:
    """Which of the run's parts these settings take: the source only (phase 0), the snapshot (phase 2 on), round 1's
    changes (rounds 3, 5), silver's rounds (rounds 3, 5, phase 2 on), gold and rounds 3 on (phase 3), the scale check
    (rounds 0, phase 2)."""
    changes = s.rounds in ("3", "5") and s.phase >= 1
    return {"source_only": s.phase == 0, "snapshot": s.phase >= 2, "round1": changes,
            "rounds": changes and s.phase >= 2, "gold": changes and s.phase >= 3,
            "scale": s.rounds == "0" and s.phase >= 2,
            "producers": s.rounds == "0" and s.phase >= 1, "app": s.rounds == "app" and s.phase >= 2}


# --- --rounds 0 -------------------------------------------------------------------------------------------------------
def want(tables: list, hs: str, hist: set | None = None) -> dict:
    """{silver table: its columns, lower case, sorted} as the run's schema shows it (tables: the schema's): <t> with
    _source, and for a table with a key <t><hs> with _source, __start_at and __end_at (vm's union views)."""
    out = {}
    for t in tables:
        cols = [c["name"].lower() for c in t["columns"]]
        out[t["name"].lower()] = sorted(cols + ["_source"])
        if any(c.get("primary_key") for c in t["columns"]) and (hist is None or t["name"] in hist):
            out[f"{t['name']}{hs}".lower()] = sorted(cols + ["_source", "__start_at", "__end_at"])
    return out


def every_table(v, tables: list) -> None:
    """Every silver table at once, against every source (tables: the schema's): each with the source's columns
    (information_schema), and each source's rows at T in it (no changes since), counted BATCH tables a query."""
    w = want(tables, v.hs, getattr(v, "hist", None))   # --plan: its scd2 tables' history only
    try:
        rows = v.q(f"SELECT lower(table_name), CONCAT_WS(',', ARRAY_SORT(COLLECT_LIST(LOWER(column_name)))) FROM "
                   f"`{v.s.catalog}`.information_schema.columns WHERE table_schema = '{v.n.schema}' GROUP BY 1")
    except (RuntimeError, OSError) as x:
        v.claim("silver-tables", False, f"information_schema.columns failed: {str(x)[:300]}")
        return
    have = {r[0]: r[1] for r in rows}
    bad = [f"missing {t}" if t not in have else f"{t} has {have[t]}" for t, c in w.items()
           if have.get(t) != ",".join(c)]
    nt = len(tables)
    v.claim("silver-tables", not bad, f"all {len(w)} silver tables for {nt} source tables, each with the source's "
                                      f"columns (information_schema.columns)" if not bad else
            f"of {len(w)}: {'; '.join(bad[:5])}"[:600])
    names = list(w)
    got: dict = {}
    try:
        for k in range(0, len(names), BATCH):
            q = " UNION ALL ".join(f"SELECT '{t}', _source, COUNT(*) FROM {v.T}.`{t}` GROUP BY _source"
                                   for t in names[k:k + BATCH])
            for t, src, c in v.q(q):
                got[(t, src)] = int(c)
    except (RuntimeError, OSError) as x:
        v.claim("silver-rows", False, f"a row-count query failed: {str(x)[:300]}")
        return
    bad = []
    for db in v.dbs:
        for line in v.read(f"counts-{db.i}.tsv").splitlines():
            t, c = line.split("\t")
            for name in (t.lower(), f"{t}{v.hs}".lower()):
                if name in w and got.get((name, v.destp[db.i]), 0) != int(c):
                    bad.append(f"{name} from {v.destp[db.i]}: {got.get((name, v.destp[db.i]), 0)} of {c}")
    v.claim("silver-rows", not bad, f"every silver table has each source's rows at T ({sum(got.values())} rows in "
                                    f"silver, over {len(w)} tables)" if not bad else "; ".join(bad[:5]))


def scale(v, run_silver, tables: list) -> None:
    """--rounds 0: silver's first round over every table, every_table, a second round with nothing new (run_silver:
    vm's, one FlowThrough round)."""
    t0 = time.time()
    st, err = run_silver(v)
    s1 = int(time.time() - t0)
    nt = len(tables)
    if not v.claim("silver-update-1", st == "COMPLETED", f"the first round over {nt} source table(s) from "
                   f"{v.s.nsrc} source(s): {s1}s" if st == "COMPLETED" else f"merge: {st} after {s1}s: {err[:600]}"):
        return
    every_table(v, tables)
    t0 = time.time()
    st, err = run_silver(v)
    s2 = int(time.time() - t0)
    v.claim("silver-update-2", st == "COMPLETED", f"a second round with no changes: {s2}s" if st == "COMPLETED"
            else f"second round: {st} after {s2}s: {err[:600]}")


def producers(v) -> None:
    """--rounds 0: whether each producer streams: Debezium Server's engine got to POLLING_TASKS and didn't fail (with
    no changes, nothing else shows a dead stream), or (SINK=kafka) each connector and its task RUNNING on the worker;
    each container's state and the errors in its log observed."""
    if getattr(v, "kafka", None):   # SINK=kafka: each connector and its task RUNNING, from the worker's REST API
        for c in (x["name"] for x in v.kafka.connectors.values()):
            st = v.kafka.status(c)
            ok = st.startswith("RUNNING RUNNING")
            v.claim(f"producer-streaming-{c}", ok,
                    f"Kafka Connect: connector {c} and its task RUNNING over {len(v.tables)} table(s)" if ok else
                    f"Kafka Connect status: {st[:500]}")
    for c in ([] if getattr(v, "kafka", None) else v.producers):
        lg = v.go(f"{v.P} logs {c} 2>&1 | grep -E 'Engine state has changed|Engine has failed' || true")
        failed = "Engine has failed" in lg
        at = engine_states(lg)
        polled = "POLLING_TASKS" in at
        v.claim(f"producer-streaming-{c}", polled and not failed,
                f"Debezium Server streaming over {len(v.tables)} table(s): its task started at "
                f"{at.get('STARTING_TASKS', '?')} and polled from {at['POLLING_TASKS']}" if polled and not failed else
                f"the engine didn't get to POLLING_TASKS, or failed: {lg.strip()[-500:]}")
    for c in v.producers:   # each container's state and the errors in its log
        state = v.go(f"{v.P} inspect -f '{{{{.State.Status}}}} since {{{{.State.StartedAt}}}}' {c} 2>&1 || true")
        errs = v.go(f"{v.P} logs {c} 2>&1 | grep -c ERROR || true").strip()
        first = v.go(f"{v.P} logs {c} 2>&1 | grep -m2 ERROR || true").replace("\n", " ")[:700]
        v.observe(f"producer-{c}", f"{state.strip()[:80]}; log lines with ERROR: {errs}; the first: {first}")


def engine_states(log: str) -> dict:
    """{state: the time of day it was reached} from Debezium Server's "Engine state has changed from 'A' to 'B'"
    lines (the first time each)."""
    out: dict = {}
    for line in log.splitlines():
        st, t = re.search(r"to '([A-Z_]+)'", line), re.search(r"\d\d:\d\d:\d\d", line)
        if st and "Engine state has changed" in line:
            out.setdefault(st[1], t[0] if t else "?")
    return out
