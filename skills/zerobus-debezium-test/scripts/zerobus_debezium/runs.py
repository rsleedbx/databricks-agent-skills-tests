"""runs: what the callers (run_all, scale_grid) share: python -m zerobus_debezium.vm runs as child processes, each from
one copy of the skills folder, each on its own port, and what each one's result file says.

    rs = runs.Runs(results_dir)
    rs.start("crdb", ["--profile", p, "--vm-ip", ip], port=30040)
    rs.wait()   # each run: rs.done[name] = Result(...)

A run is a child process (its own signal handlers, its own cleanup on SIGINT/SIGTERM, its stdout in <name>.log),
not a thread: vm.main installs signal handlers, which only a main thread can. The copy is taken once, when Runs is
made, so editing the checkout during a scale grid changes no run in it (vm.py's steps start model-sql.py and the other
scripts as files, read when each step runs).
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field

from zerobus_debezium import names, settings, snaps

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.normpath(os.path.join(HERE, "..", "..", ".."))
REPO = os.path.dirname(SKILLS)
GAP_S = 2   # at least, between two runs' starts
EPOCH_WAIT_S = 300   # for a run to say its epoch before the next starts
PORTS = (30040, 30063)   # the shared firewall group's range for the callers' runs (vm.free_port's top)
ENGINE = {**{e: e for e in settings.ENGINES}, **{v: k for k, v in names.SHORT.items()}}   # crdb or cockroachdb, ...


def engine(name: str) -> str:
    """The engine's full name from it or its short name (names.SHORT: crdb, yb, pg, mssql, ...)."""
    if name not in ENGINE:
        raise ValueError(f"engine {name}: one of {', '.join(sorted(ENGINE))}")
    return ENGINE[name]


def route(e: str, given: list[str]) -> list[str]:
    """The flags each engine runs with through vm.py, unless given: SILVER=merge, remote_query where it reads the
    snapshot through the connection (files for CockroachDB's EXPORT, Informix's and Db2's export.py), and
    YugabyteDB through Debezium Server's Zerobus sink."""
    def has(f: str) -> bool:   # --flag value or --flag=value
        return any(x == f or x.startswith(f + "=") for x in given)
    out = []
    if not has("--silver"):
        out += ["--silver", "merge"]
    if not has("--snap") and snaps.default_snap("vm", e) != settings.Settings.snap:
        out += ["--snap", snaps.default_snap("vm", e)]
    if not has("--sink") and e == "yugabytedb":
        out += ["--sink", "zerobus"]
    return out


def parser(prog: str, doc: str) -> argparse.ArgumentParser:
    """A caller's flags for where the runs go, which every caller has: the workspace (--profile, --catalog) and the
    host (--vm-ip or --lima, --vm-user, --ssh-key)."""
    ap = argparse.ArgumentParser(prog=f"python -m zerobus_debezium.{prog}", description=doc.split("\n\n")[0],
                                 allow_abbrev=False)
    ap.add_argument("--profile", required=True)
    ap.add_argument("--catalog", default=None, help="default: the workspace's (lfc_rest.target_catalog)")
    ap.add_argument("--vm-ip", default=None)
    ap.add_argument("--lima", default=None)
    ap.add_argument("--vm-user", default=settings.Settings.vm_user)
    ap.add_argument("--ssh-key", default=settings.Settings.ssh_key)
    return ap


def workspace_argv(a) -> list[str]:
    """The workspace flags for vm.py (and sweep) from a caller's parsed flags: --catalog only when given."""
    return ["--profile", a.profile, *(["--catalog", a.catalog] if a.catalog else [])]


def host_argv(a) -> list[str]:
    """The host flags for vm.py (and sweep) from a caller's parsed flags."""
    return ["--lima", a.lima] if a.lima else ["--vm-ip", a.vm_ip, "--vm-user", a.vm_user, "--ssh-key", a.ssh_key]


def need_python() -> str:
    """Why this interpreter can't run vm.py's steps, or ""."""
    import importlib.util
    for name in ("sqlglot", "yaml"):   # only whether they're installed: the parsing is statschema's
        if importlib.util.find_spec(name) is None:
            return (f"python {sys.executable} can't import {name}: make the venv (python3 -m venv ~/.venvs/lfc && "
                    f"~/.venvs/lfc/bin/pip install pyyaml sqlglot) and run with it")
    return ""


@dataclass
class Result:
    name: str
    rc: int | None
    passed: int = 0
    failed: int = 0
    first_failure: str = ""
    epoch: str = ""
    version: str = ""
    minutes: int = 0
    gold: str = ""   # the gold view's name, "" with none
    failures: list = field(default_factory=list)   # every failed claim, "<claim>: <observation>" (300 characters)


def result(name: str, md: str, log: str, rc: int | None, minutes: int = 0) -> Result:
    """A run's claims from its result file (vm.report: "| `claim` | PASS |" rows, the source's version), and its
    epoch from the log's first line ("run <epoch>: ...")."""
    text = open(md).read() if os.path.exists(md) else ""
    lines = open(log, errors="replace").read().splitlines() if os.path.exists(log) else []
    rows = re.findall(r"^\| `([^`]*)` \| (PASS|FAIL) \| (.*) \|$", text, re.MULTILINE)
    fails = [f"{c}: {o}" for c, r, o in rows if r == "FAIL"]
    if not rows:   # no report (a prerequisite missing): the log's first error says why
        fails = [x for x in lines if x.startswith(("FAIL", "stopped", "vm:"))][:1]
    epoch = next((m.group(1) for x in lines for m in [re.match(r"run ([0-9]{10}):", x)] if m), "")
    ver = re.search(r"^- Source: (.*), image ", text, re.MULTILINE)
    gold = re.search(r"; gold: (\S+)$", text, re.MULTILINE)
    return Result(name, rc, sum(r == "PASS" for _, r, _ in rows), sum(r == "FAIL" for _, r, _ in rows),
                  (fails[0] if fails else "")[:200].replace("|", " ").replace("\t", " "), epoch,
                  ver.group(1) if ver else "", minutes, gold.group(1) if gold and gold.group(1) != "none" else "",
                  [x[:300] for x in fails])


class Runs:
    """vm.py runs, in parallel, from one copy of the skills folder; logs and result files in results."""

    def __init__(self, results: str, skills: str = SKILLS):
        self.results = results
        os.makedirs(results, exist_ok=True)
        self.copy = tempfile.mkdtemp(prefix="dbz-runs-")
        shutil.copytree(skills, os.path.join(self.copy, "skills"),
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"))
        self.running: dict[str, tuple] = {}
        self.done: dict[str, Result] = {}
        self.last = 0.0
        self.last_name = ""

    def start(self, name: str, argv: list[str], port: int) -> None:
        """python -m zerobus_debezium.vm argv --src-port port --out <results>/<name>.md, its output in <name>.log.
        Once the run started last has said its epoch ("run <epoch>: ...", taken after its sign-in), and in a later
        second: a run's names hold its epoch, so two runs with one epoch would share their principal, containers and
        schemas and stop each other."""
        if name in self.running or name in self.done:
            raise ValueError(f"a run named {name} already: one name a run (its log and result file)")
        self.after_last_epoch()
        time.sleep(max(0.0, self.last + GAP_S - time.time()))
        self.last = time.time()
        self.last_name = name
        md, log = (os.path.join(self.results, f"{name}.{x}") for x in ("md", "log"))
        env = {**os.environ, "PYTHONPATH": os.path.join(self.copy, "skills", "zerobus-debezium-test", "scripts")}
        f = open(log, "w")
        p = subprocess.Popen([sys.executable, "-u", "-m", "zerobus_debezium.vm", *argv, "--src-port", str(port),
                              "--out", md], stdout=f, stderr=subprocess.STDOUT, env=env, cwd=self.copy,
                             start_new_session=True)   # a terminal's Ctrl-C reaches it once, from wait()
        self.running[name] = (p, f, md, log, time.time())

    def after_last_epoch(self, sleep=time.sleep) -> None:
        """Until the run started last has said its epoch (or ended, or EPOCH_WAIT_S passed), then until a second
        after it."""
        if not self.last_name:
            return
        log = os.path.join(self.results, f"{self.last_name}.log")
        end = time.time() + EPOCH_WAIT_S
        while time.time() < end:
            text = open(log, errors="replace").read() if os.path.exists(log) else ""
            got = re.search(r"^run ([0-9]{10}):", text, re.M)
            if got:
                sleep(max(0.0, int(got.group(1)) + 1 - time.time()))
                return
            run = self.running.get(self.last_name)
            if run is None or run[0].poll() is not None:
                return
            sleep(1)

    def reap(self) -> list[Result]:
        """The runs that ended since the last call."""
        out = []
        for name, (p, f, md, log, t0) in list(self.running.items()):
            if p.poll() is None:
                continue
            f.close()
            del self.running[name]
            self.done[name] = r = result(name, md, log, p.returncode, int((time.time() - t0) // 60))
            out.append(r)
        return out

    def wait(self, every: float = 10, upto: int = 0, say=print) -> None:
        """Until at most upto runs are left running; a run's end said as it ends. Ctrl-C: SIGTERM to each run (vm.py
        takes it as Ctrl-C: its report and cleanup still run), then waited for."""
        try:
            while len(self.running) > upto:
                for r in self.reap():
                    say(f"done {r.name}: exit {r.rc}, {r.passed} passed, {r.failed} failed ({r.minutes} min)")
                if len(self.running) > upto:
                    time.sleep(every)
        except KeyboardInterrupt:
            say("stopping: the runs clean up before they end")
            self.stop()
            raise

    def stop(self) -> None:
        """SIGTERM to each run still running (vm.py takes it as Ctrl-C: its report and cleanup still run), and wait
        for it. A Ctrl-C while waiting doesn't cut a cleanup short."""
        for p, *_ in self.running.values():
            p.terminate()
        for p, *_ in self.running.values():
            while True:
                try:
                    p.wait()
                    break
                except KeyboardInterrupt:
                    continue
        self.reap()

    def close(self) -> None:
        """The runs stopped if any are left (a Ctrl-C between starts), then the copy removed: never under a run."""
        if self.running:
            self.stop()
        shutil.rmtree(self.copy, ignore_errors=True)


def ports(first: int = PORTS[0]):
    """Ports from first, wrapping within the range (vm.free_port takes the next free one if one is held)."""
    p = first
    while True:
        yield p
        p = p + 1 if p < PORTS[1] else PORTS[0]


def stamp() -> str:
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())


def default_results(kind: str) -> str:
    return os.path.expanduser(f"~/.lfc-test/results/{kind}-{stamp()}")
