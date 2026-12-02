"""fanin_test.py: one database end to end through the fan-in, the test behind each docs/database-connect page.

  engine   your side, zerobus-debezium-test (model tpch; Db2 tpcb): the database, the snapshot as of T in a Volume,
           Debezium Server with the Zerobus sink, the change log, and the skill's own silver checked against the
           source: zerobus_debezium.vm, in this process, with a round hook calling `round` after rounds 1 to 3
           (ROUNDS). Then the fan-in silver's update times, and that run's containers removed from the VM (their logs
           kept first when it failed). The run is removed at its end and the fan-in after it (its bundle destroyed,
           its schema dropped) unless --keep.
  cleanup  --epoch <run>: what a kept or stopped run left, by its names (vm --cleanup), then its fan-in.
  round    the fan-in after the skill's round ROUND: this skill's bundle (fanin_dbz_zbus) on the run's log and
           Volume, into its own schema, deployed on round 1, its job run, and every fan-in silver table against the
           skill's silver of that round (compare.py). One line a round in <source>-rounds.jsonl. engine calls it in
           process; as a step it reads ROUND, CATALOG and SCHEMA from the environment (a caller's own round hook).

    PROFILE=<cli profile> CATALOG=<catalog> VM_IP=<vm> WAREHOUSE=<warehouse id> \\
      python3 -I skills/lfc-fanin/scripts/fanin_test.py engine --source pg --source-type POSTGRESQL

RESULTS (default ~/.lfc-test/results/fanin): <source>-skill.md/.log/.json, <source>-rounds.jsonl, <source>-times.json;
fanin_page.py writes the docs page from them. VM_USER (azureuser) and SSH_KEY: the VM's login, as for the skill.
ARCHIVE: where the bundle installs lfc-change-source and lfc-fanin from (default: this repo's main). NSRC: source
databases feeding the one log (default 1; more: each in its own silver schema, then the fan-in's n:1 views). Every process it
starts gets no standard input, and arguments go as lists: nothing waits on a terminal or splits on a comma.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "lfc-packages" / "scripts"))   # a checkout: the installer
from lfc_packages import archive  # noqa: E402

ARCHIVE = archive("refs/heads/main")
TERMINAL = ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")
# the skill's rounds the fan-in follows: every round its round hook is called after (round 3 kills and restarts
# the producers; the fan-in reads each source's replays_ns from _sources.yaml, as the skill's history leaves them out)
ROUNDS = (1, 2, 3)


def results_dir() -> Path:
    """FANIN_RESULTS (what engine passes to its round hook: debezium-zerobus.sh keeps its claims in an array named
    RESULTS, which bash doesn't export), else RESULTS, else ~/.lfc-test/results/fanin."""
    d = Path(os.environ.get("FANIN_RESULTS") or os.environ.get("RESULTS") or Path.home() / ".lfc-test/results/fanin").expanduser()
    d.mkdir(parents=True, exist_ok=True)
    return d


def run(cmd: list[str], log: Path | None = None, cwd: Path | None = None, env: dict | None = None) -> int:
    """A command with no standard input, its output appended to `log` (or discarded): its exit status."""
    with (open(log, "a") if log else open(os.devnull, "w")) as out:
        return subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT, cwd=cwd,
                              env={**os.environ, **(env or {})}, check=False).returncode


def names(source: str, schema: str) -> tuple[str, str]:
    """The fan-in's name and schema for a run of the skill (its schema ends in the run's id)."""
    e = schema.rsplit("_", 1)[-1]
    return f"fanin-{source}-{e}", os.environ.get("FANIN_SCHEMA") or f"fanin_{source}_{e}"


def bundle_env(name: str, schema: str, fan_schema: str, source_type: str) -> dict:
    cat = os.environ["CATALOG"]
    return {"BUNDLE_VAR_pipeline_name": name, "BUNDLE_VAR_connector_type": "fanin_dbz_zbus",
            "BUNDLE_VAR_dest_catalog": cat, "BUNDLE_VAR_dest_schema": fan_schema,
            "BUNDLE_VAR_change_log": f"{cat}.{schema}.cdc_log", "BUNDLE_VAR_snapshot_volume": f"/Volumes/{cat}/{schema}/snapshot",
            "BUNDLE_VAR_source_type": source_type, "BUNDLE_VAR_tests_repo_archive": os.environ.get("ARCHIVE") or ARCHIVE}


def bundle_dir(name: str) -> Path:
    """The fan-in's own copy of this skill's bundle, <results>/bundles/<name>: the CLI keeps a bundle's deployment
    state in its folder (.databricks), so fan-ins deployed from one folder side by side would update each other's job.
    Made once (its state kept for the next round and cleanup), from the bundle without that state."""
    d = results_dir() / "bundles" / name
    if not d.exists():
        shutil.copytree(HERE.parent / "bundle", d, ignore=shutil.ignore_patterns(".databricks"))
    return d


def start_run(bundle: Path, env: dict, log: Path, tries: int = 3) -> str:
    """The fan-in job started (bundle run --no-wait): its run id from the Run URL the CLI prints, or "". A start
    that printed no run id is tried again (a connection failure); one that did isn't, so a job never runs twice."""
    for _ in range(tries):
        p = subprocess.run(["databricks", "bundle", "run", "fanin_job", "-t", "test", "--no-wait", "-p", os.environ["PROFILE"]],
                           stdin=subprocess.DEVNULL, capture_output=True, text=True, cwd=bundle,
                           env={**os.environ, **env}, check=False)
        with open(log, "a") as f:
            f.write(p.stdout + p.stderr)
        got = re.findall(r"/runs/(\d+)", p.stdout + p.stderr)
        if got:
            return got[-1]
        time.sleep(30)
    return ""


def wait_run(w, run_id: str, timeout: int = 3600) -> str:
    """That run waited for by its state: "<life cycle> <result>". The CLI's own wait can drop on a network blip (it
    did, 2026-12-01: the round counted as failed while the run went on); a read that fails is tried again."""
    t0 = time.time()
    while True:
        try:
            st = w.jobs.get_run(int(run_id)).state
        except Exception:  # noqa: BLE001  a connection failure: read again
            st = None
        life = st.life_cycle_state.value if st and st.life_cycle_state else ""
        if life in TERMINAL or time.time() - t0 > timeout:
            return f"{life} {st.result_state.value if st and st.result_state else ''}".strip() or "timed out"
        time.sleep(30)


def fanin_round(source: str, source_type: str, schema: str, rnd: int) -> dict:
    """One fan-in round (module doc): appended to <source>-rounds.jsonl, and returned."""
    from databricks.sdk import WorkspaceClient

    import compare
    import pipeline_times
    profile, res = os.environ["PROFILE"], results_dir()
    w = WorkspaceClient(profile=profile)
    name, fan = names(source, schema)
    env, log, bundle, t0 = bundle_env(name, schema, fan, source_type), res / f"{source}-fanin.log", bundle_dir(name), time.time()
    deployed = rnd != 1 or run(["databricks", "bundle", "deploy", "-t", "test", "-p", profile], log, bundle, env) == 0
    rid = start_run(bundle, env, log) if deployed else ""
    st = wait_run(w, rid) if rid else ("not deployed" if not deployed else "bundle run failed")   # this round's run
    sys.path.insert(0, str(HERE.parent.parent / "lfc-change-source" / "scripts"))
    from lfc_change_source.engine import Warehouse
    cmp = compare.compare(Warehouse(os.environ["WAREHOUSE"], w), w, os.environ["CATALOG"], schema, fan)
    upd = (pipeline_times.times(w, f"{name}-silver") or [{}])[-1]
    out = {"round": rnd, "fanin_job": st, "fanin_schema": fan, "job_s": round(time.time() - t0),
           "compare": {"tables": cmp["tables"], "equal": cmp["equal"]}, "silver_update": upd,
           "differ": sorted(t for t, c in cmp["by_table"].items() if not c["equal"]),
           # each differing table's two sides (count and digest, or the error): what a look after starts from
           "differ_detail": {t: {k: c.get(k) for k in ("a", "b", "error") if k in c}
                             for t, c in cmp["by_table"].items() if not c["equal"]}}
    return record(source, out)


def record(source: str, out: dict) -> dict:
    """One round's line in <source>-rounds.jsonl."""
    with open(results_dir() / f"{source}-rounds.jsonl", "a") as f:
        f.write(json.dumps(out) + "\n")
    return out


def round_passed(r: dict) -> bool:
    return r["fanin_job"] == "TERMINATED SUCCESS" and r["compare"]["tables"] > 0 and r["compare"]["equal"] == r["compare"]["tables"]


def vm(cmd: str) -> subprocess.CompletedProcess:
    ssh = ["ssh", "-o", "ConnectTimeout=20"] + (["-i", os.environ["SSH_KEY"]] if os.environ.get("SSH_KEY") else [])
    return subprocess.run(ssh + [f"{os.environ.get('VM_USER', 'azureuser')}@{os.environ['VM_IP']}", cmd],
                          stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)


def vm_engine(source: str, skills: Path) -> str:
    """zerobus_debezium.vm's --engine for SOURCE (a short name, names.SHORT), when vm runs that engine, else "".
    Importing vm first puts its sibling skills' packages ahead of any installed copy, for what imports them later."""
    sys.path.insert(0, str(skills / "zerobus-debezium-test" / "scripts"))
    from zerobus_debezium import names, settings, vm  # noqa: F401
    return next((e for e, short in names.SHORT.items() if short == source and e in settings.VM_RUNS), "")


# Db2's model: tpch's fill fails there (SQL0138N, lfc-source-datagen), so tpcb
MODEL = {"db2": "tpcb"}


def engine_args(eng: str) -> list[str]:
    """The engine's part of vm's flags for this test (the docs page shows the same): --engine, --silver merge, the
    model (MODEL, else tpch), the snapshot vm takes for it (--snap remote_query where it needs it, else its files),
    YugabyteDB through Debezium Server's Zerobus sink (vm's only route there)."""
    from zerobus_debezium import settings
    return ["--engine", eng, "--silver", "merge", "--model", MODEL.get(eng, "tpch"),
            *(["--snap", "remote_query"] if eng in settings.VM_ENGINES and eng != "cockroachdb" else []),
            *(["--sink", "zerobus"] if eng == "yugabytedb" else [])]


def vm_args(eng: str, out: Path | None, keep: bool = False) -> list[str]:
    """vm's flags for this test: the run's (from the environment), the engine's (engine_args), --keep left for a look
    after."""
    env = os.environ
    return ["--profile", env["PROFILE"], "--catalog", env["CATALOG"], "--vm-ip", env["VM_IP"], "--warehouse",
            env["WAREHOUSE"], *engine_args(eng), "--nsrc", env.get("NSRC", "1"),
            *(["--keep"] if keep else []), *(["--out", str(out)] if out else []), *(["--vm-user", env["VM_USER"]] if env.get("VM_USER") else []),
            *(["--ssh-key", env["SSH_KEY"]] if env.get("SSH_KEY") else []),
            *(["--src-port", env["SRC_PORT"]] if env.get("SRC_PORT") else [])]


def run_vm(eng: str, source: str, source_type: str, copy: Path, log: Path, out: Path, keep: bool = False) -> int:
    """zerobus_debezium.vm from the copy, in this process, its output appended to log, with fanin_round after each
    of its rounds 1 to 3 (round_hook); its exit status. Its signal handling is put back after."""
    from zerobus_debezium import vm as zvm
    assert Path(zvm.__file__).resolve().is_relative_to(copy.resolve()), zvm.__file__   # the copy's, not the checkout's

    def fanin(rnd: int, catalog: str, schema: str) -> bool | str:
        if rnd not in ROUNDS:
            return f"skipped: the fan-in is held to rounds {ROUNDS} (fanin_test.ROUNDS)"
        try:
            return round_passed(fanin_round(source, source_type, schema, rnd))
        except Exception as x:   # vm only records it: the round's line says it failed, so the test does too
            record(source, {"round": rnd, "fanin_job": f"raised {type(x).__name__}: {str(x)[:300]}", "fanin_schema": "",
                            "job_s": 0, "compare": {"tables": 0, "equal": 0}, "silver_update": {}})
            raise
    sigs = {k: signal.getsignal(k) for k in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    with open(log, "a") as f, contextlib.redirect_stdout(f), contextlib.redirect_stderr(f):
        try:
            return zvm.main(vm_args(eng, out, keep), round_hook=fanin)
        finally:
            for k, h in sigs.items():
                signal.signal(k, h)


def fanin_cleanup(source: str, source_type: str, schema: str) -> list[str]:
    """The fan-in of a run (its schema ends in the run's epoch): its bundle destroyed (the job), its schema dropped.
    What was removed, or why not."""
    sys.path.insert(0, str(HERE.parent.parent / "lfc-rest" / "scripts"))
    from lfc_rest import Rest, uc
    name, fan = names(source, schema)
    env, log, done = bundle_env(name, schema, fan, source_type), results_dir() / f"{source}-fanin.log", []
    # target test: each fan-in its own state (root_path by its name), so this removes this run's job only
    rc = run(["databricks", "bundle", "destroy", "-t", "test", "--auto-approve", "-p", os.environ["PROFILE"]], log,
             bundle_dir(name), env)
    done.append(f"bundle destroy ({name}'s job): exit {rc}")
    if os.environ.get("FANIN_SCHEMA"):   # a schema of the caller's: not this run's to drop
        return done + [f"schema {fan} left (FANIN_SCHEMA)"]
    try:
        uc.delete_schema(Rest.connect(os.environ["PROFILE"]), f"{os.environ['CATALOG']}.{fan}")
        done.append(f"schema {fan} dropped")
    except Exception as x:  # noqa: BLE001  said; not there is fine
        done.append(f"schema {fan}: {str(x)[:120]}")
    return done


def engine(source: str, source_type: str, keep: bool = False) -> dict:
    """One database end to end (module doc): the skill with the round hook, both silvers' times, the VM cleaned."""
    for k in ("PROFILE", "CATALOG", "VM_IP", "WAREHOUSE"):
        if not os.environ.get(k):
            sys.exit(f"{k} is needed")
    res, skills = results_dir(), HERE.parent.parent
    (res / f"{source}-rounds.jsonl").unlink(missing_ok=True)
    copy = Path(tempfile.mkdtemp(prefix=f"fanin-{source}."))   # a copy: editing the skills can't change this run
    shutil.copytree(skills, copy / "skills", ignore=shutil.ignore_patterns("__pycache__"))
    (res / f"{source}-skill.log").unlink(missing_ok=True)
    eng = vm_engine(source, copy / "skills")   # before anything imports the sibling packages (vm_engine)
    if not eng:
        sys.exit(f"--source {source}: one of zerobus_debezium.vm's engines (names.SHORT)")
    from databricks.sdk import WorkspaceClient

    import pipeline_times
    t0 = time.time()
    rc = run_vm(eng, source, source_type, copy, res / f"{source}-skill.log", res / f"{source}-skill.md", keep)
    text = (res / f"{source}-skill.log").read_text(errors="replace")
    e = (re.search(r"run (\d+):", text) or [None, ""])[1]
    schema = (re.search(rf"schema {re.escape(os.environ['CATALOG'])}\.([a-z0-9_]+)", text) or [None, ""])[1]
    skill = {"source": source, "source_type": source_type, "skill_exit": rc, "skill_pass": len(re.findall(r"^PASS", text, re.MULTILINE)),
             "skill_fail": len(re.findall(r"^FAIL", text, re.MULTILINE)), "run": e, "schema": schema, "skill_s": round(time.time() - t0)}
    (res / f"{source}-skill.json").write_text(json.dumps(skill) + "\n")
    w = WorkspaceClient(profile=os.environ["PROFILE"])
    skp = (re.search(rf'pipeline "([A-Za-z0-9_.-]*-dbz-silver-{e})"', text) or [None, ""])[1]
    name = names(source, schema)[0] if schema else ""
    (res / f"{source}-times.json").write_text(json.dumps({"skill": pipeline_times.times(w, skp) if skp else [],
                                                           "fanin": pipeline_times.times(w, f"{name}-silver") if name else []}) + "\n")
    if e:
        if rc != 0:   # keep the containers' state and last lines before they go
            got = vm(f"for c in $(sudo podman ps -a --format '{{{{.Names}}}}' | grep -E -- '-{e}(-|$)'); do echo == $c; "
                     f"sudo podman inspect --format '{{{{.State.Status}}}} exit={{{{.State.ExitCode}}}} oom={{{{.State.OOMKilled}}}}' $c; "
                     "sudo podman logs --tail 40 $c 2>&1; done")
            (res / f"{source}-containers.log").write_text(got.stdout + got.stderr)
        vm(f"sudo podman ps -a --format '{{{{.Names}}}}' | grep -E -- '-{e}(-|$)' | xargs -r sudo podman rm -f")
    shutil.rmtree(copy, ignore_errors=True)
    removed = fanin_cleanup(source, source_type, schema) if eng and schema and not keep else []
    rf = res / f"{source}-rounds.jsonl"
    rounds = [json.loads(x) for x in rf.read_text().splitlines() if x.strip()] if rf.exists() else []
    return {**skill, "rounds": [{k: r[k] for k in ("round", "fanin_job", "compare")} for r in rounds], "removed": removed,
            "passed": rc == 0 and not skill["skill_fail"] and all(round_passed(r) for r in rounds)
            and [r["round"] for r in rounds] == list(ROUNDS)}   # every round it is held to, once


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="One database end to end through the fan-in")
    ap.add_argument("step", choices=["engine", "round", "cleanup"])
    ap.add_argument("--source", required=True, help="zerobus-debezium-test's SOURCE: mssql, pg, mysql, oracle, db2, informix, crdb, yb")
    ap.add_argument("--source-type", required=True, help="lfc-fanin's source_type: SQLSERVER, POSTGRESQL, ...")
    ap.add_argument("--keep", action="store_true", help="engine: leave the run and its fan-in (vm engines)")
    ap.add_argument("--epoch", type=int, help="cleanup: the run whose leftovers go (vm's --cleanup, then its fan-in)")
    a = ap.parse_args(argv)
    if a.step == "cleanup":   # what a kept or stopped run left: vm's own cleanup by its names, then the fan-in's
        eng = vm_engine(a.source, HERE.parent.parent)
        if not eng or not a.epoch:
            sys.exit("cleanup: --epoch, and a source zerobus_debezium.vm runs")
        from zerobus_debezium import vm as zvm
        rc = zvm.main(vm_args(eng, None) + ["--cleanup", str(a.epoch)])
        print(json.dumps({"vm_cleanup": rc, "fanin": fanin_cleanup(a.source, a.source_type, f"run_{a.epoch}")}))
        sys.exit(rc)
    if a.step == "round":   # from a caller's round hook command: its ROUND, CATALOG and SCHEMA
        r = fanin_round(a.source, a.source_type, os.environ["SCHEMA"], int(os.environ["ROUND"]))
        print(json.dumps(r))
        sys.exit(0 if round_passed(r) else 1)
    r = engine(a.source, a.source_type, a.keep)
    print(json.dumps(r))
    sys.exit(0 if r["passed"] else 1)


if __name__ == "__main__":
    main()
