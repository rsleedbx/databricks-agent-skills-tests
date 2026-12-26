#!/usr/bin/env python3
"""lfc_disk_guard: warn (never delete) when the containers' disk is filling; run by lfc-disk-guard.timer every 5 min.

    lfc_disk_guard.py            check once: at or above THRESHOLD % used on WATCH, a warning to LOG and the journal
    lfc_disk_guard.py --force    the same report whatever the disk use (to check what it would say)

The warning names the 10 largest .ldf files under WATCH and, in each running SQL Server container, each database's log
size and log_reuse_wait_desc (what keeps its log from being reused: LOG_BACKUP, AVAILABILITY_REPLICA, REPLICATION...).
Settings: /etc/lfc-disk-guard.env (THRESHOLD=80, WATCH=/var/lib/containers, LOG=/var/log/lfc-disk-guard.log).
The sa password is read inside each container from its own MSSQL_SA_PASSWORD; it never reaches a host command line.
Standard library only (python3 3.8 or later), installed by slot-vm-setup.sh as /usr/local/sbin/lfc-disk-guard.
"""
from __future__ import annotations

import datetime
import os
import shutil
import subprocess
import sys

ENV_FILE = "/etc/lfc-disk-guard.env"
DEFAULTS = {"THRESHOLD": "80", "WATCH": "/var/lib/containers", "LOG": "/var/log/lfc-disk-guard.log"}
LOG_QUERY = ("SET NOCOUNT ON; SELECT d.name, d.log_reuse_wait_desc, CAST(ls.total_log_size_mb AS int) "
             "FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) ls WHERE d.database_id > 4")
SQLCMD = ('SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -b -h -1 -W '
          '-s " " -Q "' + LOG_QUERY + '"')


def settings(path: str = ENV_FILE) -> dict:
    """DEFAULTS, overridden by path's KEY=VALUE lines (a missing file: the defaults)."""
    out = dict(DEFAULTS)
    try:
        with open(path) as f:
            for line in f:
                k, eq, v = line.strip().partition("=")
                if eq and k in out:
                    out[k] = v
    except FileNotFoundError:
        pass
    return out


def used_percent(path: str) -> int:
    """path's filesystem: used space in whole percent, as df rounds it (up)."""
    u = shutil.disk_usage(path)
    return -(-u.used * 100 // (u.used + u.free)) if u.used + u.free else 0


def largest_ldf(root: str, n: int = 10) -> list[tuple[int, str]]:
    """The n largest .ldf files under root (same filesystem only), as (bytes, path), largest first."""
    dev, found = os.stat(root).st_dev, []
    for d, dirs, files in os.walk(root):
        dirs[:] = [x for x in dirs if _same_dev(os.path.join(d, x), dev)]
        for f in files:
            if f.lower().endswith(".ldf"):
                p = os.path.join(d, f)
                try:
                    found.append((os.stat(p).st_size, p))
                except OSError:
                    pass
    return sorted(found, reverse=True)[:n]


def _same_dev(p: str, dev: int) -> bool:
    try:
        return os.lstat(p).st_dev == dev and not os.path.islink(p)
    except OSError:
        return False


def sql_containers(run=subprocess.run) -> list[str]:
    """Running containers whose image is SQL Server's."""
    p = run(["podman", "ps", "--format", "{{.Names}} {{.Image}}"], capture_output=True, text=True, check=False)
    return [ln.split()[0] for ln in p.stdout.splitlines() if len(ln.split()) == 2 and "mssql/server" in ln.split()[1]]


def container_logs(name: str, run=subprocess.run) -> list[str]:
    """name's databases, one line each: name, log_reuse_wait_desc, log MB; one line saying why when it can't be read."""
    try:
        p = run(["podman", "exec", name, "bash", "-c", SQLCMD], capture_output=True, text=True, timeout=30, check=False)
    except subprocess.TimeoutExpired:
        return ["    (not readable: no answer in 30 s)"]
    if p.returncode != 0:
        return ["    (not readable: sa login or container not ready)"]
    rows = [r.split() for r in p.stdout.splitlines() if r.strip()]
    return [f"    {r[0]:<24} {r[1]:<24} {r[2]} MB" for r in rows if len(r) == 3]


def report(cfg: dict, used: int, run=subprocess.run) -> list[str]:
    """The warning's lines."""
    u = shutil.disk_usage(cfg["WATCH"])
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines = [f"{now} WARN {cfg['WATCH']} {used}% used (threshold {cfg['THRESHOLD']}%): "
             f"{u.used / 2**30:.0f} GB used, {u.free / 2**30:.0f} GB free", "  largest .ldf files:"]
    lines += [f"    {size / 2**30:8.1f} GB  {p}" for size, p in largest_ldf(cfg["WATCH"])]
    for c in sql_containers(run):
        lines += [f"  {c}:", *container_logs(c, run)]
    return lines


def main(argv: list[str]) -> int:
    if argv and argv[0] not in ("--force",):
        print(__doc__.strip().split("\n\n")[0])
        return 2
    cfg = settings()
    used = used_percent(cfg["WATCH"])
    if used < int(cfg["THRESHOLD"]) and not argv:
        return 0
    lines = report(cfg, used)
    text = "\n".join(lines) + "\n"
    with open(cfg["LOG"], "a") as f:
        f.write(text)
    subprocess.run(["logger", "-t", "lfc-disk-guard"], input=text, text=True, check=False)
    if argv or sys.stdout.isatty():   # under the timer systemd would put stdout in the journal a second time
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
