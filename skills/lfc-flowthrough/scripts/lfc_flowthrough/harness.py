"""harness: a flowthrough config's flowthrough_test section run on the zerobus_debezium.vm harness, one run a
warehouse (a sweep: one after another), each round's landing and silver seconds and its checks written to results.

    python3 skills/lfc-flowthrough/scripts/flowthrough_test.py plan flowthrough.yaml --profile P
    python3 skills/lfc-flowthrough/scripts/flowthrough_test.py run  flowthrough.yaml --profile P [--yes]

The config's own settings give the run's catalog (the silver schema's), its name prefix (the silver schema) and
tables a gateway; flowthrough_test gives the rest:

- source synth (the only one mapped so far): tenants written from the shape as gateway change files (--synth
  --synth-producer gateway), CT or CDC, split over synth.gateways gateways (default: tenants x the shape's tables
  over tables a gateway). No source database or VM: --vm-ip is a documentation address nothing answers on.
- warehouse: {id} is used as it is. {size} is found by name (<user>-ft-test-<size>) and made only when missing,
  serverless, one cluster, auto stop 5 minutes, a RemoveAfter tag, CAN_VIEW for users; plan names each it would
  make, run makes it only with --yes, and removes it at the end unless keep. No warehouse: the harness picks one.
- rounds: --synth-rounds, the rounds in all (round 1 builds silver, the rest are measured).
- keep: --keep (the run's schema, volumes and tables stay; `--cleanup <epoch>` removes them).
- results: a /Volumes/ folder: results-<time>.jsonl (a line a step) uploaded there; always written
  locally too (--out-dir/results.jsonl).
- gate ({prediction, decision, why_not_known}, lfc-perf-method): run refuses a test without it; plan prints it, and
  each results line carries it.
- ladder ({start, target, factor, vary: tenants, budget_s, continue_on_superlinear}): the tenants grown step by step
  on one warehouse, one run a step. After each step: each phase's (land, silver, round) growth ratio for 2x N over
  the steady rounds (the warm round apart) and its class. The ladder stops on a superlinear phase (exit 3) unless
  continue_on_superlinear, and on a failed step; a step the fit of the steps run so far predicts over the round
  budget, and every step after it, is recorded as predicted, not run.
- hot (the shape's tables the config puts on AUTO CDC: flowthrough_plan's table methods): the synthetic gateways
  write each table's snapshot into staging too (--synth-engine sqlserver), and lfc_flowthrough.hot_check runs as the
  harness's round hook: after round 1 the hot AUTO CDC pipeline reading the gateways' staging (no land job), each
  round the seconds until its silver equals the round's expected state (a results line's "hot"), then (vm's close,
  before its cleanup) the pipeline stopped, checked idle and deleted, its silver schema and code folder dropped.
  A round not caught up fails the run.
- source connection (real gateways, lfc_flowthrough.conn_check): the config itself deployed by apply (its gateways on
  its connections; hot-only (every table on AUTO CDC, no job: two tenants or more), or merge and hybrid with the jobs
  apply makes (one tenant or more), whose rounds run in this process); transport gateway; round 0 the snapshot in
  silver, then each round changes written on the source through
  --source-sql (a command reading SQL on stdin, its database the first argument) or --source-contract (a source
  contract's sql_cmd), the expected state read through the UC connection, silver waited for; then stop (keep) or
  remove, and the check's rows deleted from the source. Its warehouse: {id}, or none (one picked); rounds 3 or more.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime
import functools
import json
import math
import os
import re
import sys
import tempfile
import time
import traceback
from dataclasses import dataclass, field

from lfc_change_source.engine import Warehouse
from lfc_flowthrough import ladder as lad

SIZES = Warehouse.SIZES

NO_VM = "192.0.2.1"   # TEST-NET-1: synth runs read no source, the harness only wants an address
# the route the sizing runs measured: one SQL Server database, file snapshots shared, silver by MERGE on log slices
ROUTE = ["--engine", "sqlserver", "--snap", "files", "--one-database", "--silver", "merge", "--shared-snapshot",
         "--silver-log-slice", "files", "--silver-history-ends", "--silver-key-filter", "5000", "--phase", "2"]
REMOVE_AFTER_DAYS = 7
SUPERLINEAR_EXIT = 3
GATE_FIX = ("flowthrough_test.gate: required to run; add gate: {prediction: what the run should show, decision: which "
            "choice changes if it doesn't, why_not_known: why the docs, system tables and earlier runs can't settle it} "
            "(lfc-perf-method step 1)")
_STAMP = re.compile(r"\[\+(\d+)s\]\s*$")


HOT_ENGINE = "sqlserver"   # --synth-engine: the snapshot in staging, SQL Server's cursor grammar (the route's engine)


def shape_names(path: str) -> list:
    """A shape file's table names (its first column, after the header)."""
    with open(os.path.expanduser(path)) as f:
        return [x.split("\t", 1)[0] for x in f.read().splitlines()[1:] if x.strip()]


def hot_of(s, shape: str) -> list:
    """The shape's tables the config puts on AUTO CDC (flowthrough_plan's table methods: hot table objects, the mode's
    rule, a table object's own bulk method; every synth tenant has every table): the hot check's tables, [] for none."""
    from lfc_log_silver import flowthrough_plan as fp
    names = shape_names(shape)
    return [t for t in fp.hot_of(s, fp.table_methods(s, names, {}, 1)) if t in names]


@dataclass
class Point:
    """One step of the sweep or ladder: its label, warehouse choice ({id} or {size}), the harness argv (warehouse
    filled in at run time), and the step (index, what it varies, its value; tenants: its tenants)."""
    label: str
    warehouse: dict | None
    argv: list = field(default_factory=list)
    step: dict = field(default_factory=dict)


def warehouses_of(test: dict) -> list:
    """flowthrough_test.warehouse as a list ([None]: the harness picks one)."""
    w = test.get("warehouse")
    return [None] if w is None else list(w) if isinstance(w, list) else [w]


def shape_tables(path: str) -> int:
    """A shape file's table count (its lines after the header)."""
    with open(os.path.expanduser(path)) as f:
        return max(0, sum(1 for x in f if x.strip()) - 1)


def gateways_for(s, test: dict, tables: int, per_gw: int, tenants: int | None = None) -> int:
    """synth.gateways, else the tenants' tables over tables a gateway; 1 to the tenant count (tenants: a ladder
    step's, else synth.tenants)."""
    syn = test["synth"]
    t = tenants or syn["tenants"]
    n = syn.get("gateways") or math.ceil(t * tables / max(1, s.tables_per_gateway or per_gw))
    return max(1, min(int(n), t))


def points(s, test: dict, profile: str, shape: str, out_dir: str, per_gw: int = 250) -> list:
    """The sweep's or ladder's steps: a Point a warehouse (a sweep) or a tenant count (a ladder, its one warehouse),
    each argv the harness's (zerobus_debezium.vm) for this config."""
    syn, tables, hot = test["synth"], shape_tables(shape), hot_of(s, shape)

    def argv(tenants: int) -> list:
        a = ["--profile", profile, "--catalog", s.catalog, "--vm-ip", NO_VM, *ROUTE,
             "--model", syn.get("model", "tpce"), "--nsrc", str(tenants), "--synth", "--synth-shape", shape,
             "--synth-master", syn["master"], "--synth-producer", "gateway",
             "--synth-gateways", str(gateways_for(s, test, tables, per_gw, tenants)),
             "--synth-capture", syn.get("capture", "ct"), "--synth-rounds", str(test.get("rounds", 4)),
             "--prefix", s.schema]
        return (a + (["--synth-engine", HOT_ENGINE] if hot else [])
                + (["--keep"] if test.get("keep") else []))

    def wlabel(w):
        return "auto" if w is None else w.get("size") or w["id"]
    out = []
    if test.get("ladder"):
        w = warehouses_of(test)[0]
        for i, n in enumerate(lad.steps(test["ladder"])):
            label = f"n{n}"
            out.append(Point(label, w, [*argv(n), "--out", os.path.join(out_dir, f"{label}.md")],
                             {"index": i, "vary": "tenants", "value": n, "tenants": n, "warehouse": wlabel(w)}))
        return out
    for i, w in enumerate(warehouses_of(test)):
        label = wlabel(w)
        out.append(Point(label, w, [*argv(syn["tenants"]), "--out", os.path.join(out_dir, f"{label}.md")],
                         {"index": i, "vary": "warehouse", "value": label, "tenants": syn["tenants"], "warehouse": label}))
    return out


def gate_of(test: dict) -> dict | None:
    """flowthrough_test.gate when its three fields are all given, else None."""
    g = test.get("gate") or {}
    return g if all(str(g.get(k) or "").strip() for k in ("prediction", "decision", "why_not_known")) else None


def budget_s(s, test: dict) -> int:
    """The ladder's round budget: ladder.budget_s, else the config's round minutes x 60."""
    return int((test.get("ladder") or {}).get("budget_s") or s.round_minutes * 60)


def workload(test: dict, shape: str, hot: bool = False) -> str:
    """The workload a result names: synth:<model>, the shape file, the capture; with the hot check, "with
    --synth-engine sqlserver and a hot pipeline" (the snapshot in staging too: not the same run as without)."""
    syn = test["synth"]
    return (f"synth:{syn.get('model', 'tpce')} shape {os.path.basename(shape)} capture {syn.get('capture', 'ct')}"
            + (f" with --synth-engine {HOT_ENGINE} and a hot pipeline" if hot else ""))


def warehouse_name(user_name: str, size: str) -> str:
    """The sweep's warehouse of a size for a user: <user>-ft-test-<size>."""
    return re.sub(r"[.-]", "", user_name.split("@")[0]).lower() + f"-ft-test-{size}"


def make_warehouse(api, name: str, size: str, today: datetime.date | None = None) -> str:
    """The sweep's warehouse of a size made (engine.Warehouse.make), RemoveAfter a week out: its id. [x]"""
    after = (today or datetime.date.today()) + datetime.timedelta(days=REMOVE_AFTER_DAYS)
    return Warehouse.make(api, name, size, after.isoformat(), "flowthrough-test")


HISTORY_CLAIM = re.compile(r"^(PASS|FAIL) (history[\w.-]*):", re.M)   # a run's history claims (zerobus_debezium's names)


def history_of_hot(hot: dict, scd2: bool) -> dict | None:
    """A connection run's history record (result["history"]) for an SCD type 2 deployment: the check's own history
    summary (conn_check.result()), ok only when it says so. None when the deployment keeps no history. A deployment
    that keeps history with no summary recorded is a failure, never a silent pass."""
    if not scd2:
        return None
    h = (hot or {}).get("history")
    if h is None:
        return {"ok": False, "error": "SCD type 2, but the connection check recorded no history claim"}
    return {**h, "ok": bool(h.get("ok"))}


def history_of_output(text: str, scd2: bool) -> dict | None:
    """A synthetic run's history record for an SCD type 2 deployment, from its output's history claims (PASS or FAIL
    history-<table> and history-current-<table>, zerobus_debezium's): ok when there are claims and none failed. None
    when the deployment keeps no history. No claim line at all is a failure: the run checked no history."""
    if not scd2:
        return None
    got = HISTORY_CLAIM.findall(text)
    failed = [n for r, n in got if r == "FAIL"]
    out = {"ok": bool(got) and not failed, "claims": len(got), "failed": failed[:10]}
    if not got:
        out["error"] = "SCD type 2, but the run's output has no history claim"
    return out


def rounds_of(text: str) -> dict:
    """A harness run's output read: its epoch, round 1's build seconds, each later round's write-and-land and silver
    seconds (from the [+Ns] stamps), and its PASS and FAIL counts."""
    lines = text.splitlines()
    stamped = [(i, int(_STAMP.search(x).group(1)), x) for i, x in enumerate(lines) if _STAMP.search(x)]

    def at(prefix):
        return next(((i, t) for i, t, x in stamped if re.match(prefix, x)), None)

    m = re.search(r"^run (\d{10}):", text, re.M)
    out: dict = {"epoch": m.group(1) if m else ""}
    c1, w1 = at(r"PASS changes-1\b"), at(r"OBSERVED silver-work-round-1\b")
    if c1 and w1:
        out["build_s"] = w1[1] - c1[1]
    rounds = []
    for n in range(2, 100):
        c, w = at(rf"PASS changes-{n}\b"), at(rf"OBSERVED silver-work-round-{n}\b")
        if not (c and w):
            break
        prev = max((t for i, t, _ in stamped if i < c[0]), default=c[1])
        rounds.append({"round": n, "land_s": c[1] - prev, "silver_s": w[1] - c[1]})
    out["rounds"] = rounds
    out["pass"] = sum(x.startswith("PASS") for x in lines)
    out["fail"] = sum(x.startswith("FAIL") for x in lines)
    out["failed"] = [x[5:].strip() for x in lines if x.startswith("FAIL")][:20]
    return out


def run_harness(argv: list, log: str, vm_main=None) -> tuple[int, str]:
    """zerobus_debezium.vm's main(argv) in this process, its output (and its children's) into log: (exit, text)."""
    if vm_main is None:
        from zerobus_debezium import vm
        vm_main = vm.main
    sys.stdout.flush()
    sys.stderr.flush()
    with open(log, "w") as f:
        saved = os.dup(1), os.dup(2)
        os.dup2(f.fileno(), 1)
        os.dup2(f.fileno(), 2)
        try:
            with contextlib.redirect_stdout(f), contextlib.redirect_stderr(f):
                try:
                    rc = vm_main(list(argv)) or 0
                except SystemExit as x:
                    rc = x.code if isinstance(x.code, int) else 1
        finally:
            f.flush()
            os.dup2(saved[0], 1)
            os.dup2(saved[1], 2)
            os.close(saved[0])
            os.close(saved[1])
    with open(log) as f:
        return rc, f.read()


def local_shape(api, shape: str, work: str) -> str:
    """The shape as a local file: a /Volumes/ path downloaded into work, else the path itself. [x]"""
    if not shape.startswith("/Volumes/"):
        return os.path.expanduser(shape)
    p = os.path.join(work, os.path.basename(shape))
    with open(p, "wb") as f:
        f.write(api.download(shape))
    return p


def plan_text(s, test: dict, pts: list, user_name: str, have: dict, hot: list = ()) -> str:
    """What run would do, nothing made: each run's warehouse (used, found or to be made) and harness argv."""
    syn, ladder = test["synth"], test.get("ladder")
    g = gate_of(test)
    lines = (["gate:", f"  prediction: {g['prediction']}", f"  decision: {g['decision']}",
              f"  why_not_known: {g['why_not_known']}"] if g else ["gate: missing; run refuses: " + GATE_FIX])
    if ladder:
        lines.append(f"flowthrough test: a ladder of synth tenants ({syn.get('capture', 'ct')}) into {s.catalog}, "
                     f"steps {', '.join(str(p.step['value']) for p in pts)} on one warehouse, "
                     f"{test.get('rounds', 4)} rounds a step (round 2 warms, the rest are fit), round budget "
                     f"{budget_s(s, test)}s, {'goes on after' if ladder.get('continue_on_superlinear') else 'stops at'}"
                     f" a superlinear phase, {'kept' if test.get('keep') else 'removed after each run'}")
    else:
        lines.append(f"flowthrough test: {syn['tenants']} synth tenants ({syn.get('capture', 'ct')}) into {s.catalog}, "
                     f"{test.get('rounds', 4)} rounds a warehouse, {len(pts)} warehouse(s) one after another, "
                     f"{'kept' if test.get('keep') else 'removed after each run'}")
    for p in pts:
        if p.warehouse is None:
            w = "the harness picks a running warehouse"
        elif "id" in p.warehouse:
            w = f"warehouse {p.warehouse['id']} (given)"
        else:
            name = warehouse_name(user_name, p.warehouse["size"])
            w = (f"warehouse {name} ({have[name]}, found)" if have.get(name)
                 else f"warehouse {name} ({SIZES[p.warehouse['size']]}) TO MAKE"
                      + ("" if test.get("keep") else ", removed after the sweep"))
        lines += [f"- {p.label}: {w}", "  harness: zerobus_debezium.vm " + " ".join(p.argv)]
    lines.append("each run makes its own schema <prefix>_mssql_<model>_dbz_<epoch> (gateway staging volumes, change "
                 "log, silver tables) and removes it unless keep")
    if hot:
        gws = ", ".join(f"<prefix>-gw{g}-<epoch>" for g in range(1, min(gws_of(pts), 3) + 1)) + \
            (", ..." if gws_of(pts) > 3 else "")
        lines += ["hot pipeline <run schema>_hot (AUTO CDC, continuous, CAN_VIEW for users): "
                  f"{len(hot)} table(s): {', '.join(hot[:10])}{', ...' if len(hot) > 10 else ''}",
                  "  source: staging (each gateway's snapshot, then its change files)",
                  f"  gateways: {gws} (synthetic: their staging volumes in the run's schema, no pipeline)",
                  "  no land job is made",
                  "  silver: schema <run schema>_hot, and code folder ~/.flowthrough/<run schema>; after the rounds, "
                  "before the run's cleanup, the pipeline stopped, checked idle, deleted, then both dropped (with "
                  "keep: stopped, kept)"]
    if test.get("results"):
        lines.append(f"results: {test['results'].rstrip('/')}/results.jsonl")
    return "\n".join(lines)


def gws_of(pts: list) -> int:
    """The most gateways any run has (its --synth-gateways)."""
    return max((int(p.argv[p.argv.index("--synth-gateways") + 1]) for p in pts if "--synth-gateways" in p.argv),
               default=0)


def run_name(p, test: dict, jobs=None) -> str:
    """The route a source connection run is named by (its times file, its results line): the config's transport, then
    _hot (no jobs: hot-only) or _hybrid (jobs and hot pipelines), which have no stage expectations of their own; a
    merge run is the plain transport, the route the stage expectations measure; then _<variant> for the label
    flowthrough_test.variant gives (a login granted only the tenant schemas: scoped). Tenants on more than one landing
    are named mixed (its stage expectations are partial: no bands yet)."""
    variant = f"_{test['variant']}" if test.get("variant") else ""
    if len(p.settings.landings) > 1:
        return "mixed" + variant
    jobs = p.jobs if jobs is None else jobs   # the jobs apply recorded once run; the plan's before
    kind = "_hot" if not jobs else "_hybrid" if p.hot else ""
    return p.settings.route + kind + variant


def landings_text(p) -> str:
    """A mixed plan's landings, each with its route, its tenants and its real gateways (a debezium_zerobus landing runs
    Debezium Server: no gateway)."""
    from lfc_log_silver.flowthrough_config import STAGED
    out = []
    for L in p.settings.landings:
        staged = L.route in STAGED
        gws = [g for g in p.gateways if set(g.tenants) & set(L.tenants)] if staged else []
        what = f"{len(gws)} real gateway(s)" if staged else "Debezium Server, no gateway"
        out.append(f"{L.name} ({L.route}): {len(L.tenants)} tenant(s) ({', '.join(L.tenants)}), {what}")
    return "; ".join(out)


def connection_refusals(test: dict, p, runner) -> list:
    """Why flowthrough_test run would refuse a source connection config (the gate, the warehouse form, the plan's
    refusals (conn_check.refusals), the rounds, the source command): plan prints these too and exits 2 for them, so
    a plan that exits 0 is one run would start."""
    from lfc_flowthrough import conn_check as cc
    why = []
    if gate_of(test) is None:
        why.append("flowthrough_test.gate: missing (run refuses): " + GATE_FIX)
    w = test.get("warehouse")
    if isinstance(w, list) or (w and "id" not in w):
        why.append("warehouse {id} or none (no sweep, no size)")
    why += cc.refusals(p)
    rounds = int(test.get("rounds", 4))
    if rounds < cc.MIN_ROUNDS:
        why.append(f"rounds {rounds}: {cc.MIN_ROUNDS} or more (round 3 is the first delete)")
    if runner is None:
        why.append("no source command: --source-sql, --source-contract or SRC_SQL (the source's SQL command)")
    if test.get("variant") and not re.fullmatch(r"[a-z]+", str(test["variant"])):
        why.append(f"flowthrough_test.variant {test['variant']!r}: lowercase letters only (a label, no names)")
    return why


def connection_plan_text(s, test: dict, p, source_cmd: str, why: list = ()) -> str:
    """What a source connection run does, nothing made: the gate, the refusals, apply's plan, the rounds of changes,
    teardown."""
    from lfc_flowthrough import conn_check as cc
    g = gate_of(test)
    lines = (["gate:", f"  prediction: {g['prediction']}", f"  decision: {g['decision']}",
              f"  why_not_known: {g['why_not_known']}"] if g else ["gate: missing; run refuses: " + GATE_FIX])
    if why:
        lines += [f"refused: {w}" for w in why]
    rounds = int(test.get("rounds", 4))
    tail = f"{'stopped and kept' if test.get('keep') else 'removed'} at the end"
    if len(p.settings.landings) > 1:
        lines += [f"flowthrough test: source connection, {len(p.tenants)} tenants on {len(p.settings.landings)} landings "
                  f"(tenants on different routes): {landings_text(p)}; {rounds} rounds of changes after the snapshot, {tail}"]
        lines += mixed_lines(test, p)
    else:
        lines += [f"flowthrough test: source connection, {len(p.tenants)} tenants on {len(p.gateways)} real gateway(s), "
                  f"{'hot-only' if not p.jobs else 'with its jobs (land, silver run here per round)'}, "
                  f"{rounds} rounds of changes after the snapshot, {tail}"]
    lines += [f"waits: a change round reaches silver within {int(test.get('wait_s', cc.WAIT_S))} s (flowthrough_test.wait_s), "
              f"the snapshot within {int(test.get('snapshot_wait_s', cc.SNAPSHOT_WAIT_S))} s (flowthrough_test.snapshot_wait_s)"]
    lines += ["epoch <epoch>: assigned when the run applies (a rerun keeps its deploy row's), so the "
              "names below carry <epoch>", "", "apply makes (run --yes):",
              *("  " + x for x in p.summary().splitlines()), "",
              f"source writes: {(source_cmd.split() or ['(none: --source-sql, --source-contract or SRC_SQL)'])[0]} ... "
              f"(each round: {cc.CHANGE_ROWS} rows inserted a (tenant, table) above its largest key + "
              f"{cc.ID_GAP:,}, the round before's updated, one of two rounds before deleted)",
              "expected state: through the UC connection (remote_query), a count and digest a (tenant, table)",
              "teardown: apply remove --delete (hot pipelines stopped idle, then deleted; gateways; schemas), then "
              "the check's rows deleted from the source (keep: stopped, and the rows stay with the kept silver; the "
              "removal statements are printed)",
              f"stage marks: {run_name(p, test)}-n{len(p.tenants)}.times"]
    if test.get("results"):
        lines.append(f"results: {test['results'].rstrip('/')}/results.jsonl")
    return "\n".join(lines)


def mixed_lines(test: dict, p) -> list:
    """A mixed plan's hold and claims, as run makes them (flowthrough_test.hold, faster; conn_check's claims)."""
    faster = test.get("faster") or p.settings.landings[0].name
    out = [f"claims (results, each round): not_held_back (the faster landing {faster}'s round overlaps each other landing's "
           "round: it started before the other ended and ended before it), own_landing_only (no tenant's rows in another "
           "landing's table), each_tenant_correct"]
    h = test.get("hold")
    if h:
        k = int(h.get("rounds", 1))
        rounds = f"round {'1' if k == 1 else f'1..{k}'}"
        out.append(f"hold: landing {h['landing']} (debezium_zerobus): its producer stopped for {rounds} (the other landings' "
                   f"tenants must catch up, its own must not); started again before round {k + 1}, which must catch them up")
    return out


def workspace(profile: str | None):
    """A signed-in WorkspaceClient (apply's gateways take one): the profile, or the environment's login."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.core import Config
    return WorkspaceClient(config=Config(**({"profile": profile} if profile else {})))


def source_runner(a):
    """The source's SQL command: --source-contract's sql_cmd, else --source-sql, else SRC_SQL; None for none."""
    from lfc_source_contract.srcsql import Runner
    if a.source_contract:
        return Runner.from_contract(a.source_contract)
    cmd = a.source_sql or os.environ.get("SRC_SQL", "")
    return Runner(cmd) if cmd else None


def connection_main(a, text: str, s, test: dict, check=None) -> int:
    """flowthrough_test source connection: plan prints connection_plan_text with the refusals (exit 2 when there are
    any, for plan and run alike); run (--yes) runs conn_check.ConnCheck and writes its results line and the run's
    times file (<route>-n<N>.times, stage_check's marks). check(text, w, session, runner, **kw): ConnCheck by default
    (tests pass a fake)."""
    from lfc_flowthrough import conn_check as cc
    from lfc_log_silver import flowthrough_plan as fp
    p = fp.plan(text, epoch=fp.EPOCH_AT_APPLY)   # apply assigns the epoch when the run applies (B31)
    runner = source_runner(a)
    why = connection_refusals(test, p, runner)
    if any(L.route == "debezium_zerobus" for L in p.settings.landings):   # the secrets the run reads are in their scope
        from lfc_rest import Rest

        from lfc_flowthrough import deploy
        why += deploy.secret_refusals(Rest.connect(a.profile), p)
    print(connection_plan_text(s, test, p, runner.cmd if runner else "", why))
    if why:
        return 2
    if a.cmd == "plan":
        return 0
    if not a.yes:
        print("run: would deploy the config above; again with --yes", file=sys.stderr)
        return 2
    from lfc_rest import Rest
    ws = workspace(a.profile)
    api = Rest.of(ws)
    w = test.get("warehouse")
    session = Warehouse(w["id"], api) if w else Warehouse.pick(api)
    out_dir = a.out_dir or tempfile.mkdtemp(prefix="ft-test-")
    os.makedirs(out_dir, exist_ok=True)
    klass = cc.ConnCheck
    if p.settings.landings[0].route == "lfc_bronze":   # its own landing reads the bronze tables (bronze_check)
        from . import bronze_check
        klass = bronze_check.BronzeCheck
    chk = (check or klass)(text, ws, session, runner, rounds=int(test.get("rounds", 4)),
                           keep=bool(test.get("keep")), profile=a.profile,
                           wait_s=float(test.get("wait_s", cc.WAIT_S)),
                           snapshot_wait_s=float(test.get("snapshot_wait_s", cc.SNAPSHOT_WAIT_S)))
    t, rc, failure = time.time(), 0, None
    try:
        chk.run()
    except Exception as e:  # noqa: BLE001 -- in the results line; the teardown ran
        print(f"source connection check failed: {type(e).__name__}: {e}", file=sys.stderr)
        print(traceback.format_exc(), file=sys.stderr, end="")   # the whole reason, in the run log
        rc, failure = 1, e
    name = run_name(p, test, getattr(chk, "jobs", None))   # None (deploy never got that far): the plan's
    r = {"gate": gate_of(test), "workload": f"connection:{s.connection} {len(p.tenants)} tenants",
         "route": name, "n": len(p.tenants), "status": "run", "warehouse_id": getattr(session, "id", ""),
         "wall_s": round(time.time() - t), "hot": chk.result()}
    hist = history_of_hot(r["hot"], bool(p.settings.history))
    if hist is not None:
        r["history"] = hist
        if not hist["ok"]:
            print(f"history: FAILED ({hist.get('error') or hist.get('failed')})", file=sys.stderr)
    rc = rc or (0 if r["hot"]["ok"] and (hist is None or hist["ok"]) else 1)
    # a failed run's marks are its own: the ones it got through, failed_at (when it failed) and the error class, so
    # stage_check shows the stages it completed and doesn't judge its total
    failed_at = None if r["hot"]["ok"] else time.time()
    r["marks"] = dict(r["hot"].get("marks") or {})
    if failed_at is not None:
        r["marks"]["failed_at"] = failed_at
        r["error"] = f"{type(failure).__name__}: {failure}" if failure is not None else "NotCaughtUp"
        r["failed_round"] = getattr(chk, "failed_round", None)
    m = r["hot"]["measured"]
    kind = "silver" if getattr(chk, "jobs", None) else "hot silver"   # merge and hybrid: the jobs' silver; hot-only: the hot tier
    print(f"{kind} {'caught up every round' if r['hot']['ok'] else 'NOT caught up'}; steady latency "
          f"{m['latency_s']}s ({m['steady_rounds']} round(s))")
    if r["hot"].get("claims"):   # a mixed run: each claim, its result
        print("claims: " + "; ".join(f"{k} {'ok' if v['ok'] else 'FAILED'}" for k, v in r["hot"]["claims"].items()))
    times = os.path.join(out_dir, f"{name}-n{len(p.tenants)}.times")
    text_times = chk.times_text()
    if failed_at is not None:
        text_times += (f"failed_at {time.strftime('%H:%M:%S', time.gmtime(failed_at))} {failed_at:.1f}\n"
                       f"# error: {r['error']}\n")
    with open(times, "w") as f:
        f.write(text_times)
    print(f"stage marks: {times}")
    body = json.dumps(r, default=str) + "\n"
    local = os.path.join(out_dir, "results.jsonl")
    with open(local, "w") as f:
        f.write(body)
    print(f"results: {local}")
    if test.get("results"):
        dest = f"{test['results'].rstrip('/')}/results-{int(time.time())}.jsonl"
        api.upload(dest, body.encode())
        print(f"results: {dest}")
    return rc


def main(argv: list | None = None, vm_main=None, connect=None, check_of=None) -> int:
    ap = argparse.ArgumentParser(prog="flowthrough_test.py", description=__doc__.split("\n\n")[0])
    ap.add_argument("cmd", choices=("plan", "run"))
    ap.add_argument("config", help="a flowthrough config (YAML) with a flowthrough_test section")
    ap.add_argument("--profile", help="the workspace's CLI profile (laptop; leave out in a workspace)")
    ap.add_argument("--out-dir", help="local folder for each run's output and results.jsonl (default: a new temp one)")
    ap.add_argument("--yes", action="store_true", help="make the warehouses plan says it would make (source "
                                                        "connection: deploy the config)")
    ap.add_argument("--source-sql", help="source connection: the source's SQL command (reads SQL on stdin, the "
                                         "database its first argument; default: SRC_SQL)")
    ap.add_argument("--source-contract", help="source connection: a source contract file whose sql_cmd writes")
    a = ap.parse_args(argv)
    from zerobus_debezium import runs   # plan and run both: the producer's apply would fail on a missing package
    why = runs.need_python()
    if why:
        print(why, file=sys.stderr)
        return 2
    from lfc_log_silver import flowthrough_config as fc
    try:
        with open(a.config) as f:
            s = fc.settings(fc.load(f.read()))
    except fc.ConfigError as x:
        print(f"{a.config}: {x}", file=sys.stderr)
        return 2
    test = s.test
    if not test:
        print(f"{a.config}: no flowthrough_test section", file=sys.stderr)
        return 2
    if a.cmd == "run" and not gate_of(test):
        print(f"{a.config}: {GATE_FIX}", file=sys.stderr)
        return 2
    if test.get("source", "synth") == "connection":
        with open(a.config) as f:
            return connection_main(a, f.read(), s, test, check=check_of)
    if connect is None:
        from lfc_rest import Rest
        connect = Rest.connect
    api = connect(a.profile)
    me = api.me()["userName"]
    out_dir = a.out_dir or tempfile.mkdtemp(prefix="ft-test-")
    os.makedirs(out_dir, exist_ok=True)
    shape = local_shape(api, test["synth"]["shape"], out_dir)
    pts = points(s, test, a.profile or "", shape, out_dir)
    if not a.profile:   # in a workspace: the harness signs in as the workspace's identity
        for p in pts:
            k = p.argv.index("--profile")
            del p.argv[k:k + 2]
    sized = {warehouse_name(me, p.warehouse["size"]) for p in pts if p.warehouse and "size" in p.warehouse}
    have = {n: Warehouse.find(api, n) for n in sorted(sized)}
    hot = hot_of(s, shape)
    print(plan_text(s, test, pts, me, have, hot))
    if a.cmd == "plan":
        return 0
    missing = [n for n, i in have.items() if not i]
    if missing and not a.yes:
        print(f"run: would make warehouse(s) {', '.join(missing)}; again with --yes to make them", file=sys.stderr)
        return 2
    made = []
    for n in missing:
        size = next(p.warehouse["size"] for p in pts if p.warehouse and warehouse_name(me, p.warehouse.get("size", "")) == n)
        have[n] = make_warehouse(api, n, size)
        made.append(n)
        print(f"made warehouse {n} ({have[n]})")
    results, rc = [], 0
    ladder = test.get("ladder")
    budget = budget_s(s, test)
    base = {"gate": gate_of(test), "workload": workload(test, shape, bool(hot))}
    check = None
    if vm_main is None:
        from zerobus_debezium import vm
        vm_main = vm.main
    done = []   # a ladder's run steps: (tenants, steady times)
    try:
        for k, p in enumerate(pts):
            pred = lad.predict(done, p.step["tenants"]) if ladder else None
            if pred and pred["round_s"] > budget:
                for q in pts[k:]:
                    results.append({**base, "step": q.step, "status": "predicted", "budget_s": budget,
                                    "predicted": lad.predict(done, q.step["tenants"]), "warehouse": q.step["warehouse"]})
                    print(f"{q.label}: predicted, not run: round {results[-1]['predicted']['round_s']}s over the "
                          f"budget {budget}s (fit of the steady rounds of {', '.join(str(n) for n, _ in done)} tenants)")
                break
            wid = None if p.warehouse is None else p.warehouse.get("id") or have[warehouse_name(me, p.warehouse["size"])]
            argv_p = [*p.argv, *(["--warehouse", wid] if wid else [])]
            log = os.path.join(out_dir, f"{p.label}.out")
            print(f"{p.label}: running (output: {log})")
            t = time.time()
            run = vm_main
            if hot:
                from lfc_flowthrough.hot_check import HotCheck
                check = HotCheck(hot, keep=bool(test.get("keep")))
                run = functools.partial(vm_main, round_hook=check)
            code, text = run_harness(argv_p, log, run)
            got = rounds_of(text)
            m = lad.steady(got["rounds"])
            r = {**base, "step": p.step, "status": "run", "warehouse": p.step["warehouse"], "warehouse_id": wid or "",
                 "exit": code, "wall_s": round(time.time() - t), **got, "measured": m, "predicted": pred}
            hist = history_of_output(text, bool(s.history))
            if hist is not None:
                r["history"] = hist
                if not hist["ok"]:
                    code = r["exit"] = code or 1
                    print(f"{p.label}: history FAILED ({hist.get('error') or hist.get('failed')})", file=sys.stderr)
            if check:
                check.teardown_quietly()   # vm closed it before its cleanup; again if that failed
                r["hot"] = check.result()
                check = None
                hm = r["hot"]["measured"]
                lat = "none" if hm["latency_s"] is None else f"{hm['latency_s']}s"
                print(f"{p.label}: hot silver {'caught up every round' if r['hot']['ok'] else 'NOT caught up'}; "
                      f"steady latency {lat} ({hm['steady_rounds']} round(s)); teardown: "
                      f"{'; '.join(r['hot']['teardown']) or 'nothing made'}"
                      + (f"; {r['hot']['error']}" if r["hot"].get("error") else ""))
                if not r["hot"]["ok"]:
                    code = code or 1
            results.append(r)
            rc = rc or code
            rs = ", ".join(f"r{x['round']} land {x['land_s']}s silver {x['silver_s']}s" for x in r["rounds"])
            print(f"{p.label}: exit {code}, PASS {r['pass']} FAIL {r['fail']}; {rs or 'no measured round'}"
                  + (f"; kept: --cleanup {r['epoch']}" if test.get("keep") and r["epoch"] else ""))
            if not ladder:
                continue
            print(f"{p.label}: steady round {m['round_s']}s (land {m['land_s']}s, silver {m['silver_s']}s, "
                  f"{m['steady_rounds']} round(s)); warm round {(m['warm'] or {}).get('round_s')}s"
                  + (f"; predicted {pred['round_s']}s" if pred else ""))
            why = None
            if code or r["fail"] or m["round_s"] is None:
                why = f"step {p.label} failed" if code or r["fail"] else f"step {p.label} has no steady round"
                rc = rc or 1
            else:
                if done:
                    r["growth"] = lad.growth(done[-1][0], done[-1][1], p.step["tenants"], m)
                    print(lad.growth_text(r["growth"]))
                    sup = lad.superlinear(r["growth"])
                    if sup and not ladder.get("continue_on_superlinear"):
                        why = (f"{', '.join(sup)} grew superlinearly from {done[-1][0]} to {p.step['tenants']} tenants: "
                               "a design problem to fix before the next N")
                        rc = rc or SUPERLINEAR_EXIT
                done.append((p.step["tenants"], m))
            if why:
                print(f"ladder stopped: {why}")
                results += [{**base, "step": q.step, "status": "not run", "reason": why, "warehouse": q.step["warehouse"]}
                            for q in pts[k + 1:]]
                break
        else:
            if ladder:
                print(f"ladder: every step run, up to the target {pts[-1].step['tenants']} tenants")
    finally:
        if check:   # the run stopped before its hot check was read: its pipeline still goes
            for line in check.teardown_quietly():
                print(f"hot check: {line}")
        body = "".join(json.dumps(r) + "\n" for r in results)
        local = os.path.join(out_dir, "results.jsonl")
        with open(local, "w") as f:
            f.write(body)
        print(f"results: {local}")
        if test.get("results") and results:
            dest = f"{test['results'].rstrip('/')}/results-{int(time.time())}.jsonl"
            api.upload(dest, body.encode())
            print(f"results: {dest}")
        if made and not test.get("keep"):
            for n in made:
                api.delete(f"/api/2.0/sql/warehouses/{have[n]}")
                print(f"removed warehouse {n}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
