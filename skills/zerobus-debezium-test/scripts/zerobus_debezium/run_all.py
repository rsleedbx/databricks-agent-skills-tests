"""run_all: the repeatable test. Runs the committed skills, unchanged, through python -m zerobus_debezium.vm, and
records which commit passed.

    python -m zerobus_debezium.run_all --profile <p> --catalog <c> --vm-ip <vm> [--sources "crdb yb"] [--port 30040]
        [--sweep] [--allow-dirty] [--no-record] [--results <dir>] [<vm.py flags for every run>]

1. Pre-flight: the skill folders it uses have no uncommitted changes (--allow-dirty runs anyway, marked in the
   summary). On a VM: SSH answers (a changed laptop IP blocks it at the VM's firewall, and every source query would
   then come back empty), lfc-source-cloud-vm's cloud-links.sh (the VM, its network rules, its disks), and
   lfc-source-podman's ensure-podman-socket.py there; with --lima, ensure-lima-podman.py. Containers run rootful
   through the root Podman socket. --sweep first removes what earlier runs left behind (zerobus_debezium.sweep
   --apply; runs younger than 2 hours are kept).
2. zerobus-workspace-setup's check.py: the Zerobus previews, and TCP to the endpoint from where the producer runs.
3. vm.py for every source in --sources (full or short names; default "crdb yb", with --lima "crdb"), in parallel,
   each on its own port from --port, from one copy of the skills folder, each cleaning up after itself. Every flag
   run_all doesn't know (--model, --sf, --nsrc, --rounds, --on-drift, ...) goes to every run; each engine gets its
   route's flags unless given (runs.route).
4. The results in --results (default ~/.lfc-test/results/zerobus-<UTC time>): check.txt, <source>.md (the run's
   result table), <source>.log, summary.md. When everything passed, from a clean checkout, one row per source goes
   into docs/lakeflow-connect-zerobus.md, "Successful runs" (--no-record skips it): commit that change with the run.
   Exit 0 only when all passed.

From a notebook or another caller: run_all.main([...]) with the same flags.
"""
from __future__ import annotations

import argparse
import os
import re
import shlex
import subprocess
import sys
import time

from zerobus_debezium import names, runs, settings, source, sweep

PODMAN, CLOUD_LINKS = "skills/lfc-source-podman", "skills/lfc-source-cloud-vm/scripts/cloud-links.sh"   # the host's
CHECKED = ("skills/zerobus-debezium-test", "skills/zerobus-workspace-setup", "skills/lfc-source-statschema",
           "skills/lfc-source-datagen", PODMAN, CLOUD_LINKS, "skills/lfc-change-source", "skills/lfc-log-silver",
           "skills/lfc-routing", "skills/lfc-rest", "skills/lfc-source-contract")
PAGE = "docs/lakeflow-connect-zerobus.md"
ROUTE = "Debezium Server → Zerobus (gRPC)"


def args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    ap = runs.parser("run_all", __doc__)
    ap.add_argument("--sources", default=None)
    ap.add_argument("--port", type=int, default=runs.PORTS[0])
    ap.add_argument("--results", default=None)
    ap.add_argument("--sweep", action="store_true")
    ap.add_argument("--allow-dirty", action="store_true")
    ap.add_argument("--no-record", action="store_true")
    return ap.parse_known_args(argv)


def git(*a: str) -> str:
    return subprocess.run(["git", "-C", runs.REPO, *a], capture_output=True, text=True, check=False).stdout.strip()


def sh(argv: list[str], out: str) -> int:
    """argv's output into out (and the caller reads it); its exit code."""
    with open(out, "w") as f:
        return subprocess.run(argv, stdout=f, stderr=subprocess.STDOUT, cwd=runs.REPO, check=False).returncode


def preflight(a: argparse.Namespace, results: str) -> tuple[str, str]:
    """(--from for check.py: a prefix that runs a command where the producer runs, the host's words for the page),
    or SystemExit(2) with why."""
    py, pod = sys.executable, os.path.join(runs.REPO, PODMAN, "scripts")
    if a.lima:
        if sh([py, f"{pod}/ensure-lima-podman.py", a.lima], f"{results}/lima.txt"):
            raise SystemExit(f"the Lima VM isn't ready: {results}/lima.txt")
        return f"limactl shell {a.lima} --", f"Laptop, Lima `{a.lima}`, no cloud storage"
    go = source.vm_run(settings.Settings(catalog=a.catalog, vm_ip=a.vm_ip, vm_user=a.vm_user, ssh_key=a.ssh_key))
    try:
        go("true")
    except (RuntimeError, OSError):
        raise SystemExit(f"no SSH to {a.vm_ip}: is this laptop's IP still allowed by the VM's firewall?") from None
    key = os.path.expanduser(a.ssh_key)
    frm = f"ssh -i {shlex.quote(key)} -o BatchMode=yes {a.vm_user}@{a.vm_ip}"
    # links to the VM and its network rules and disks (not fatal: the cloud's CLI may not be logged in)
    sh(["bash", os.path.join(runs.REPO, CLOUD_LINKS), a.vm_ip], f"{results}/cloud-links.txt")
    if sh([py, f"{pod}/ensure-podman-socket.py", "--on", frm], f"{results}/host.txt"):
        raise SystemExit(f"the VM isn't ready (rootful Podman through the socket): {results}/host.txt")
    return frm, "Cloud VM"


def version(r: runs.Result) -> str:
    """The engine and its version from the result's Source line: "CockroachDB v25.4.13"."""
    v = re.search(r"\bv?[0-9]+\.[0-9]+(\.[0-9]+)*", r.version.split(" ", 1)[-1])
    return f"{r.version.split(' ', 1)[0]} {v.group(0) if v else ''}".strip()


def summary(a, rest, commit, dirty, check_rc, check_txt, done, links) -> str:
    out = [f"# Zerobus CDC test, {time.strftime('%Y-%m-%d', time.gmtime())}", "",
           f"- Settings for every run: `{' '.join(rest) or '(the defaults)'}`",
           f"- Commit: `{commit}`{' (with uncommitted changes)' if dirty else ''} of the tests repo; profile "
           f"`{a.profile}`, catalog `{a.catalog}`, {f'Lima `{a.lima}`' if a.lima else f'VM `{a.vm_ip}`'}",
           f"- Workspace check: {'PASS' if check_rc == 0 else 'FAIL'} ({check_txt.count(chr(10) + 'PASS')} passed, "
           f"{check_txt.count(chr(10) + 'FAIL')} failed)", "",
           "| Source | Claims passed | Claims failed | Run | Exit |", "|---|---|---|---|---|"]
    out += [f"| {k} | {r.passed} | {r.failed} | {r.epoch} | {r.rc} |" for k, r in done.items()]
    for k, r in done.items():
        if r.failed or r.rc:
            out += ["", f"## {k} failures", "", *(f"- {x}" for x in (r.failures or [f"exit {r.rc}"]))]
    if links:
        out += ["", "## Cloud resources", "", *(f"- {w}: <{u}>" for w, u in links)]
    out += ["", "Each run's Databricks objects, with links, are in <source>.md (removed at the end of the run unless "
                "--keep)."]
    return "\n".join(out) + "\n"


def rows(done: dict, commit: str, where: str) -> list[str]:
    day = time.strftime("%Y-%m-%d", time.gmtime())
    return [f"| {day} | `{commit}` | {version(r)} | {ROUTE} | {where} → serverless | {r.passed} of "
            f"{r.passed + r.failed} | {r.epoch}, [run_all.py](../skills/zerobus-debezium-test/scripts/zerobus_debezium/"
            f"run_all.py) |" for r in done.values()]


def record(page: str, new: list[str]) -> bool:
    """The rows right under the header of the page's "## Successful runs" table, newest first."""
    lines, out, sec, put = open(page).read().split("\n"), [], False, False
    for x in lines:
        out.append(x)
        sec = sec or x.startswith("## Successful runs")
        if sec and not put and x.startswith("|---"):
            out += new
            put = True
    if put:
        with open(page, "w") as f:
            f.write("\n".join(out))
    return put


def main(argv: list[str] | None = None) -> int:
    a, rest = args(list(sys.argv[1:] if argv is None else argv))
    why = runs.need_python()
    if why or not (a.vm_ip or a.lima):
        print(why or "run_all: --vm-ip (a cloud VM) or --lima (a local Lima instance)", file=sys.stderr)
        return 2
    try:
        engines = list(dict.fromkeys(runs.engine(s) for s in (a.sources or ("crdb" if a.lima else "crdb yb")).split()))
    except ValueError as x:
        print(f"run_all: {x}", file=sys.stderr)
        return 2
    results = a.results or runs.default_results("zerobus")
    os.makedirs(results, exist_ok=True)
    commit = git("rev-parse", "--short", "HEAD") or "unknown"   # a copy with no .git: no commit to record
    dirty = git("status", "--porcelain", "--", *CHECKED) if commit != "unknown" else "not a git checkout"
    if dirty and not a.allow_dirty:
        print("uncommitted changes in the skills; commit them, or run from a clean checkout (git worktree add <dir> "
              f"HEAD):\n{dirty}", file=sys.stderr)
        return 2
    try:
        frm, where = preflight(a, results)
    except SystemExit as x:
        print(x, file=sys.stderr)
        return 2
    links = []
    if os.path.exists(f"{results}/cloud-links.txt"):
        links = re.findall(r"^LINK ([^:]*): (.*)$", open(f"{results}/cloud-links.txt").read(), re.MULTILINE)
    for w, u in links:
        print(f"LINK {w}: {u}")
    host = runs.host_argv(a)
    if a.sweep:
        sweep.main(["--profile", a.profile, "--catalog", a.catalog, *host, "--apply"])
    print(f"commit {commit}{' with uncommitted changes' if dirty else ''}; results in {results}")
    check_rc = sh([sys.executable, os.path.join(runs.REPO, "skills/zerobus-workspace-setup/scripts/check.py"),
                   "--profile", a.profile, "--interfaces", "grpc", "--from", frm], f"{results}/check.txt")
    check_txt = "\n" + open(f"{results}/check.txt").read()
    for x in check_txt.splitlines():
        if x.startswith(("PASS", "FAIL", "WARN")):
            print(x[:100])
    rs, port = runs.Runs(results), runs.ports(a.port)
    try:
        for e in engines:
            k = names.SHORT[e]
            rs.start(k, ["--profile", a.profile, "--catalog", a.catalog, *host, "--engine", e, *rest,
                         *runs.route(e, rest)], next(port))
            time.sleep(5)
        rs.wait()
    finally:
        rs.close()
    done = {names.SHORT[e]: rs.done[names.SHORT[e]] for e in engines}
    failed = check_rc != 0 or any(r.rc != 0 or r.failed for r in done.values())
    text = summary(a, rest, commit, dirty, check_rc, check_txt, done, links)
    with open(f"{results}/summary.md", "w") as f:
        f.write(text)
    new = rows(done, commit, where)
    with open(f"{results}/rows.md", "w") as f:
        f.write("\n".join(new) + "\n")
    page = os.path.join(runs.REPO, PAGE)
    if not failed and not a.no_record and not dirty and os.path.exists(page) and record(page, new):
        print(f"recorded in {PAGE}: commit it with the run")
    print(text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
