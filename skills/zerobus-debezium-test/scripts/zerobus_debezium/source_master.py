"""source_master: a run's source kept on the VM's JuiceFS and cloned for later runs, so they skip the source's setup
(--source-master <name>, SQL Server). The master is the source as setup leaves it, before T: each node's
/var/opt/mssql (the primary's; with --ag the secondary's too, the databases in the group), its tables filled, the
history check's audit triggers and change capture on; the run's src.env and src.pw (the passwords the data was made
with) and the group's certificates; the checks' read-backs (counts-, state- and snapT-<i> files); and master.json,
written last, saying what it was made from (key()). A run with a master clones each node's folder (juicefs clone
--preserve: metadata only, a second or so), starts its containers on the clones and takes T: no DDL, fill, triggers,
capture or read-back. A run whose master isn't there makes it: the usual setup, its nodes' data on JuiceFS, then the
nodes stopped (the capture jobs, then SHUTDOWN, the
primary first: SQL Server ignores SIGTERM), cloned into the master and started again, T after.

    m = source_master.key(s, ddl_run, shaped)     # what a master must match
    source_master.paths(name, n)                  # its folders and the run's clones
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shlex

ROOT = "/mnt/jfs/masters/vm"   # the masters, one folder each, on the VM's JuiceFS
RUNS = "/mnt/jfs/runs"         # each run's clones (its container's name), removed with the run
NODES = ("primary", "secondary")
NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]*")   # fullmatch: no leading dot, no newline
FILES = re.compile(r"^(counts|state|snapT)-\d+(-.+)?\.tsv$")   # the checks' read-backs a master keeps
HERE = os.path.dirname(os.path.abspath(__file__))
FILL = os.path.join(HERE, "..", "..", "..", "lfc-source-datagen", "scripts", "python")
ENGINES = ("sqlserver",)


def refused(s) -> str:
    """Why settings s can't take --source-master ('' when they can)."""
    if not s.source_master:
        return ""
    if not NAME.fullmatch(s.source_master):
        return "--source-master: letters, digits, '.', '_' and '-' only, not starting with '.'"
    if s.engine not in ENGINES:
        return f"--source-master: {', '.join(ENGINES)} only so far"
    if s.lima:
        return "--source-master: a cloud VM with JuiceFS at /mnt/jfs (not Lima)"
    if s.app:
        return "--source-master: a model's source, not --app"
    return ""


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def fill_code() -> str:
    """The fill's code as one hash: lfc-source-datagen's python/ scripts, its engines/ too (a change there makes other
    rows)."""
    h = hashlib.sha256()
    for root, dirs, files in os.walk(FILL):
        dirs[:] = sorted(d for d in dirs if d != "__pycache__")
        for f in sorted(files):
            if f.endswith(".py"):
                full = os.path.join(root, f)
                with open(full, "rb") as fh:
                    h.update(os.path.relpath(full, FILL).encode() + b"\0" + fh.read())
    return h.hexdigest()[:16]


def setup_code() -> str:
    """The code that sets up what a master keeps, as one hash: the history check's audit table and triggers, the CDC
    setup and capture, and the availability group's T-SQL (a change there makes another source, not other rows)."""
    import inspect

    from zerobus_debezium import audit, engines, source
    parts = [audit.SQLSERVER, inspect.getsource(audit.triggers), inspect.getsource(engines._mssql_setup),
             inspect.getsource(engines._mssql_capture)]
    with open(source.always_on.__file__) as f:
        parts.append(f.read())
    return _sha("\0".join(parts))


def key(s, ddl_run: str, shaped: str) -> dict:
    """What a master must match to stand for a run's source: the settings that shape it (engine, image, model, scale,
    sources, one database, the group, no rows, before images) and hashes of its DDL, shaped model, fill code and setup
    code."""
    return {"engine": s.engine, "image": s.src_image, "model": s.model, "sf": s.sf, "nsrc": s.nsrc,
            "one_database": s.one_database, "ag": s.ag, "empty": s.empty, "before": s.before,
            "ddl": _sha(ddl_run), "shaped": _sha(shaped), "fill": fill_code(), "setup": setup_code()}


def differs(want: dict, have: dict) -> list[str]:
    """The key's fields a master's master.json has otherwise: `name: master's -> run's`."""
    return [f"{k}: {have.get(k)!r} -> {v!r}" for k, v in want.items() if have.get(k) != v]


def paths(name: str, source: str) -> dict:
    """The master's folder and the run's clone folder (source: the run's container name)."""
    return {"master": f"{ROOT}/{name}", "run": f"{RUNS}/{source}"}


def nodes(ag: bool) -> tuple:
    return NODES if ag else NODES[:1]


def clone(src: str, dst: str) -> str:
    """dst a copy of src sharing its blocks: juicefs clone --preserve (owners kept: SQL Server's data is uid 10001's)."""
    return f"sudo -n juicefs clone --preserve {shlex.quote(src)} {shlex.quote(dst)}"


def run_dirs(p: dict, ag: bool, owner: str) -> str:
    """The run's empty data folders, SQL Server's owner (a build: the setup writes them)."""
    ds = " ".join(shlex.quote(f"{p['run']}/{x}") for x in nodes(ag))
    return f"sudo -n mkdir -p {ds} && sudo -n chown {owner} {ds}"


def clone_in(p: dict, ag: bool, rd: str) -> str:
    """A run from a master: each node's data cloned into the run's folder; its passwords and the group's certificates
    into host_dir (rd), 0600 as the run makes them."""
    q = shlex.quote
    m, r = p["master"], p["run"]
    return (f"sudo -n mkdir -p {q(r)} && " + " && ".join(clone(f"{m}/{x}", f"{r}/{x}") for x in nodes(ag))
            + f" && umask 077 && mkdir -p {q(rd)} && sudo -n cat {q(m)}/src.env > {q(rd)}/src.env"
            f" && sudo -n cat {q(m)}/src.pw > {q(rd)}/src.pw"
            f" && {{ ! sudo -n test -f {q(m)}/catalog.tsv || sudo -n cat {q(m)}/catalog.tsv > {q(rd)}/catalog.tsv; }}"
            + (f" && mkdir -p {q(rd)}/certs && chmod 777 {q(rd)}/certs && sudo -n cp -a {q(m)}/certs/. {q(rd)}/certs/"
               if ag else ""))


def save_data(p: dict, ag: bool, rd: str) -> str:
    """A build: the stopped nodes' data cloned into the master (any older copy of it gone first), with the run's
    passwords and the group's certificates, in a folder only root reads (made 700 before anything goes in). master.json
    comes last (save_meta), so a master without it is unfinished."""
    q = shlex.quote
    m, r = p["master"], p["run"]
    return (f"sudo -n rm -rf -- {q(m)} && sudo -n install -d -m 700 {q(m)} && "
            + " && ".join(clone(f"{r}/{x}", f"{m}/{x}") for x in nodes(ag))
            + f" && sudo -n cp {q(rd)}/src.env {q(rd)}/src.pw {q(m)}/"
        + f" && {{ ! test -f {q(rd)}/catalog.tsv || sudo -n cp {q(rd)}/catalog.tsv {q(m)}/; }}"
            + (f" && sudo -n cp -a {q(rd)}/certs {q(m)}/certs" if ag else "")
            + f" && sudo -n chmod 600 {q(m)}/src.env {q(m)}/src.pw")


def save_meta(p: dict, meta: dict) -> tuple[str, str]:
    """master.json (on stdin: the command and its text), written beside it and moved into place, so a cut-off write
    never looks finished."""
    m = shlex.quote(p["master"])
    return (f"sudo -n tee {m}/master.json.tmp >/dev/null && sudo -n mv {m}/master.json.tmp {m}/master.json",
            json.dumps(meta, indent=2) + "\n")


def read_meta(p: dict) -> str:
    """master.json's text, or nothing: no master (absent: 'none'; a folder without it: 'unfinished')."""
    m = shlex.quote(p["master"])
    return (f"if sudo -n test -f {m}/master.json; then sudo -n cat {m}/master.json; "
            f"elif sudo -n test -d {m}; then echo unfinished; else echo none; fi")


def save_files(p: dict) -> str:
    """The read-backs (a gzipped tar on stdin, base64) into the master's files/."""
    m = shlex.quote(p["master"])
    return f"sudo -n mkdir -p {m}/files && base64 -d | sudo -n tar -xzf - -C {m}/files"


def read_files(p: dict) -> str:
    """The master's read-backs as one tar, base64 (one line)."""
    return f"sudo -n tar -C {shlex.quote(p['master'])}/files -cf - . | base64 -w0"


def remove_run(p: dict) -> str:
    """The run's clones (cleanup)."""
    return f"sudo -n rm -rf -- {shlex.quote(p['run'])}"


def stop_capture(databases: list[str], stopped_ok: bool = False) -> str:
    """T-SQL stopping each database's CDC capture job (SQL Server Agent starts it again when it starts): its scan never
    ends, so SHUTDOWN, which waits for running statements, would wait on it. stopped_ok: a job that isn't running
    (sp_cdc_stop_job refuses it) is no error."""
    stop = "EXEC sys.sp_cdc_stop_job @job_type = N'capture';"
    if stopped_ok:
        stop = f"BEGIN TRY {stop} END TRY BEGIN CATCH END CATCH;"
    return "".join(f"USE [{d}];\n{stop}\n" for d in databases)


def stopped(containers: list[str], podman: str, seconds: int = 300) -> str:
    """The shell that waits for the containers to stop after SHUTDOWN, failing after seconds (a node still up would be
    killed by podman stop, and its data saved mid-write)."""
    return f"timeout {seconds} {podman} wait {' '.join(containers)} >/dev/null"


def shutdown(sq: str) -> str:
    """SQL Server stopped cleanly through its client (sq: a command reading T-SQL on stdin): SHUTDOWN, which ends the
    session, so its error is expected."""
    return f"echo 'SHUTDOWN;' | {sq} >/dev/null 2>&1; true"
