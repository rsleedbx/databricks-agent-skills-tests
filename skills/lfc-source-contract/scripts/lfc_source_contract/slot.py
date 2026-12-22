"""slot: a slot database (lfc-source-cloud-vm's lfc-slot on a source VM) from the laptop, through ssh (your slot key and the VM's forced command, or the VM admin
login as another owner), and its source contract (lfc-source-contract, contract 1).

    s = Slot(host="203.0.113.10", name="dbz-ms", key="~/.ssh/lfc_slot_ed25519")
    conn = s.up("sqlserver")            # {"host", "port", "user", "password", ...}; starts it if parked. Never print it
    s.sql("SELECT 1;")                  # as the engine's admin
    s.container("whoami", admin_key="~/.ssh/<admin key>", owner="me")   # a shell in its container (Db2's ASN tools)

  python3 -I slot.py sql [database] [--env]       SQL from stdin in the slot database (SLOT_HOST, SLOT_NAME, SLOT_KEY,
                                                  or SLOT_OWNER + SLOT_ADMIN_KEY [+ SLOT_ADMIN_USER]); --env: its info.
                                                  SQLCMD_FLAGS with -y asks SQL Server for long values whole
  python3 -I slot.py source [--connection <name>] [--facts <file>] [--out <file>] < up.json
                                                  the contract for a database from `lfc-slot up` (its JSON, the last
                                                  line on stdin), same settings; its sql_cmd is `slot.py sql` for it
Standard library only, and runnable as a file (no package import), so a contract's sql_cmd can name it.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path

WORD = re.compile(r"^[A-Za-z0-9_.-]+$")          # what the forced command lets through (slot-ssh.sh)
OWNER = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}$")
WAITS = (5, 15, 30, 60, 120)                     # between tries when ssh itself fails (exit 255)
SLOT_KEY = "~/.ssh/lfc_slot_ed25519"
HERE = Path(__file__).resolve()


def ssh_argv(addr: str, key: str, user: str, *remote: str, extra: tuple = (), timeout_s: int = 15) -> list[str]:
    """ssh's argv to user@addr with only that key, no prompts, a connect timeout and keepalives; remote: the command."""
    return ["ssh", "-i", os.path.expanduser(str(key)), "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
            "-o", f"ConnectTimeout={timeout_s}", "-o", "ServerAliveInterval=20", *extra, f"{user}@{addr}", *remote]


PODMAN_LOCKED = "database is locked"   # Podman's own state store busy (libpod), before the command runs


def run_retrying(run, argv: list[str], input: str | None = None, waits=WAITS, sleep=None,
                 **kw) -> subprocess.CompletedProcess:
    """run(argv, input=..., **kw) (subprocess.run's signature), tried again after each wait while ssh itself fails
    (exit 255) for a reason other than a refused key, or Podman couldn't open its own state (PODMAN_LOCKED: several
    runs' podman calls at once; the command never started); the last result."""
    for wait in (*waits, None):
        p = run(argv, input=input, **kw)
        err = p.stderr or ""
        if isinstance(err, bytes):   # a binary run (files_get)
            err = err.decode(errors="replace")
        locked = p.returncode and PODMAN_LOCKED in err
        if (p.returncode != 255 or "Permission denied" in err) and not locked or wait is None:
            return p
        print(f"{'podman state locked' if locked else 'ssh failed'} ({argv[-1] if argv else ''}); retrying in "
              f"{wait}s", file=sys.stderr)
        (sleep or time.sleep)(wait)
    return p


def ssh_run(addr: str, key: str, user: str = "azureuser", sudo: bool = True, waits=WAITS, run=subprocess.run,
            sleep=None):
    """A run(command, input=None) for the adapters: a shell command on addr over ssh (as root with sudo), retried
    while ssh itself fails (run_retrying); its output, or RuntimeError with its stderr. Without input the command goes
    on stdin (no quoting through ssh); with input, the command is bash -c's argument and input its stdin."""
    shell = ("sudo ",) if sudo else ("",)

    def go(cmd: str, input: str | None = None) -> str:
        remote = f"{shell[0]}bash -s" if input is None else f"{shell[0]}bash -c {shlex.quote(cmd)}"
        p = run_retrying(run, ssh_argv(addr, key, user, remote, timeout_s=20), input=cmd if input is None else input,
                         waits=waits, sleep=sleep, text=True, capture_output=True)
        if p.returncode:   # the end of stderr: the error follows the warnings
            err = (p.stderr or "").strip()
            raise RuntimeError(f"ssh_run: {cmd[:80]}: {err if len(err) <= 600 else '... ' + err[-600:]}")
        return p.stdout
    return go


class Fail(Exception):
    """The command's end: the message on stderr, then exit rc (2: a usage or setting refused before ssh)."""

    def __init__(self, msg: str | None, rc: int = 1):
        super().__init__(msg or "")
        self.msg, self.rc = msg, rc


class Slot:
    """One slot database. owner + admin_key: another owner's database, through the VM admin login as that owner."""

    def __init__(self, host: str, name: str, key: str = SLOT_KEY, user: str = "slot", owner: str | None = None,
                 admin_user: str = "azureuser", admin_key: str | None = None):
        if not re.match(r"^[A-Za-z0-9.:-]+$", host or ""):
            raise Fail(f"SLOT_HOST is an address: {host}", 2)
        if not WORD.match(name or ""):
            raise Fail(f"a database name is letters, digits, _ . -: {name}", 2)
        if owner is not None and not OWNER.match(owner):
            raise Fail(f"SLOT_OWNER is an owner name (a-z, 0-9, -): {owner}", 2)
        self.host, self.name, self.key, self.user = host, name, os.path.expanduser(key), user
        self.owner, self.admin_user = owner, admin_user
        self.admin_key = os.path.expanduser(admin_key) if admin_key else None

    def ssh(self, key: str, user: str) -> list[str]:
        return ssh_argv(self.host, key, user)

    def words(self) -> list[str]:
        """ssh and the words before lfc-slot's command: the forced command, or sudo lfc-slot as the owner."""
        if self.owner and self.admin_key:
            return self.ssh(self.admin_key, self.admin_user) + ["sudo", "/usr/local/sbin/lfc-slot", "--owner", self.owner]
        return self.ssh(self.key, self.user)

    def run(self, words: list[str], stdin: str | None = None, capture: bool = True,
            waits=WAITS) -> subprocess.CompletedProcess:
        """lfc-slot's words; ssh's own failures (exit 255, not a refused key) tried again after each wait."""
        for w in words:
            if not WORD.match(w):
                raise Fail(f"a word is letters, digits, _ . -: {w}", 2)
        return run_retrying(subprocess.run, self.words() + words, stdin, waits, text=True, check=False,
                            stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None)

    def _out(self, words: list[str], stdin: str | None = None) -> str:
        p = self.run(words, stdin)
        if p.returncode:
            # sqlcmd prints its errors on stdout
            raise RuntimeError(f"slot {words[0]} {self.name}: {(p.stderr.strip() or p.stdout.strip())[-400:]}")
        return p.stdout

    def up(self, engine: str, over_limit: bool = False, src: str = "") -> dict:
        """Start (or find running) the database; its login, with the password. Never print the result whole."""
        words = ["up", engine, self.name] + (["--from", src] if src else ["--empty"]) + \
            (["--over-limit"] if over_limit else [])
        info = json.loads(self._out(words).strip().splitlines()[-1])
        info.setdefault("owner", self.owner)
        return info

    def sql(self, text: str, database: str | None = None, wide: bool = False) -> str:
        """text on the engine's admin client in the database's container; its output."""
        return self._out(["sql", self.name] + ([database] if database else []) + (["--wide"] if wide else []), text)

    def info(self) -> str:
        return self._out(["info", self.name])

    # the files the database writes into a folder of its own (lfc-slot files): an export, a backup, a changefeed's
    def files_path(self, folder: str) -> str:
        """The folder made, owned so the database writes there: its path in the database's container."""
        return self._out(["files", self.name, "path", folder]).strip()

    def files_ls(self, folder: str) -> list:
        """[(path under the folder, bytes, mtime ns)], oldest first: the order the database wrote them."""
        out = []
        for ln in self._out(["files", self.name, "ls", folder]).splitlines():
            r, n, m = ln.rsplit("\t", 2)
            out.append((r, int(n), int(m)))
        return out

    def files_get(self, folder: str, paths: list) -> bytes:
        """The files at paths (as files_ls gives them) as one tar."""
        p = run_retrying(subprocess.run, self.words() + ["files", self.name, "get", folder],
                         "".join(f"{x}\n" for x in paths).encode(), WAITS, check=False, capture_output=True)
        if p.returncode:
            raise RuntimeError(f"slot files get {self.name}: {p.stderr.decode(errors='replace').strip()[-400:]}")
        return p.stdout

    def files_rm(self, folder: str) -> str:
        return self._out(["files", self.name, "rm", folder]).strip()

    def container_name(self, owner: str) -> str:
        return f"lfc-slot-{owner}-{self.name}"

    def container(self, cmd: str, admin_key: str, owner: str, detached: bool = False, root: bool = True) -> str:
        """cmd in the database's container through the VM admin login (podman exec), for setup beyond SQL; detached:
        left running (a capture agent); root False: as the container's own user (Informix: dbaccess on its PATH)."""
        c = self.container_name(owner)
        remote = (f"sudo podman exec {'-d ' if detached else ''}{'-u 0 ' if root else ''}{shlex.quote(c)} "
                  f"bash -lc {shlex.quote(cmd)}")
        p = subprocess.run(self.ssh(os.path.expanduser(admin_key), self.admin_user) + [remote], text=True,
                           capture_output=True, check=False)
        if p.returncode:
            raise RuntimeError(f"container {c}: {cmd[:80]}: {(p.stderr or p.stdout).strip()[-600:]}")
        return p.stdout

    def setup(self, steps: list, admin_key: str | None = None, owner: str | None = None, log=print) -> None:
        """An engine's setup steps (run_steps) on this database: sql on its admin client, shell steps in its
        container through the VM admin login."""
        def shell(text, detached, root):
            if not admin_key or not owner:
                raise ValueError(f"{self.name}: a shell step needs the VM admin login (admin_key) and the owner")
            return self.container(text, admin_key, owner, detached=detached, root=root)
        run_steps(steps, lambda text, db: self.sql(text, db), shell, log=log, name=self.name)


def run_steps(steps: list, sql, shell, log=print, sleep=None, name: str = "") -> None:
    """An engine's setup steps, in order: ("sql", text[, database]) -> sql(text, database or None);
    ("shell" | "shell_detached" | "shell_default", text) -> shell(text, detached, root) in the database's container
    (shell_default: as the container's own user); ("sleep", seconds). Each step's output is logged."""
    for kind, text, *where in steps:
        first = text.splitlines()[0][:100] if text else ""
        log(f"setup {name}: {kind} {first}" if name else f"setup: {kind} {first}")
        if kind == "sql":
            out = sql(text, where[0] if where and where[0] else None)
        elif kind in ("shell", "shell_detached", "shell_default"):
            out = shell(text, kind == "shell_detached", kind != "shell_default")
        elif kind == "sleep":
            out = (sleep or time.sleep)(int(text))
        else:
            raise ValueError(f"unknown setup step {kind}")
        if out and out.strip():
            log("  " + out.strip().replace("\n", "\n  ")[-800:])

def from_env(name: str | None = None) -> Slot:
    """The Slot the SLOT_* settings name (the contract's sql_cmd sets them)."""
    e = os.environ
    if not e.get("SLOT_HOST") or not (name or e.get("SLOT_NAME")):
        raise Fail("set SLOT_HOST and SLOT_NAME", 2)
    owner = e.get("SLOT_OWNER") or None
    if owner and not e.get("SLOT_ADMIN_KEY"):
        raise Fail("SLOT_OWNER needs SLOT_ADMIN_KEY (the VM admin login)", 2)
    return Slot(e["SLOT_HOST"], name or e["SLOT_NAME"], key=e.get("SLOT_KEY") or SLOT_KEY, owner=owner,
                admin_user=e.get("SLOT_ADMIN_USER") or "azureuser", admin_key=e.get("SLOT_ADMIN_KEY"))


def sql_cmd(s: Slot) -> str:
    """The contract's sql_cmd for s: `slot.py sql` with its settings, as words (none may hold a space)."""
    env = [f"SLOT_HOST={s.host}", f"SLOT_NAME={s.name}"]
    if os.environ.get("SLOT_KEY"):
        env.append(f"SLOT_KEY={s.key}")
    if s.owner:
        env += [f"SLOT_OWNER={s.owner}", f"SLOT_ADMIN_KEY={s.admin_key}", f"SLOT_ADMIN_USER={s.admin_user}"]
    words = ["env", *env, "python3", "-I", str(HERE), "sql"]
    for w in words:
        if re.search(r"\s", w):
            raise Fail(f"{w.split('=')[0]} has a space: the contract's sql_cmd is words", 2)
    return " ".join(words)


def contract(up: dict, s: Slot, connection: str = "", facts: str = "") -> dict:
    """The source contract for the database `lfc-slot up` answered: the password only without a connection."""
    c = {"contract": 1, "name": up["name"], "engine": up["engine"], "host": up["host"], "port": up["port"],
         "user": up["user"]}
    c.update({k: up[k] for k in ("database", "service") if up.get(k)})
    if connection:
        c["connection"] = connection
    elif up.get("password"):
        c["password"] = up["password"]
    c["sql_cmd"] = sql_cmd(s)
    if facts:
        c["facts"] = facts
    return c


def slot_sql(argv: list[str]) -> int:
    """stdin as SQL in the slot database ([database]); --env: its info. The SQL's exit status."""
    s = from_env()
    if "--env" in argv:
        return s.run(["info", s.name], capture=False).returncode
    # the database is the first word; a client's own flags after it (a harness's "$SRC_SQL $DB -F |") are ignored,
    # as slot-sql.sh did
    db = argv[:1] if argv and argv[0] and not argv[0].startswith("-") else []   # "" (an unset $DB): the default
    wide = "-y" in (os.environ.get("SQLCMD_FLAGS") or "")
    words = ["sql", s.name, *db, *(["--wide"] if wide else [])]
    return s.run(words, sys.stdin.read(), capture=False).returncode


def slot_source(argv: list[str]) -> int:
    conn = facts = out = ""
    a = list(argv)
    while a:
        o = a.pop(0)
        if o in ("--connection", "--facts", "--out") and a:
            v = a.pop(0)
            conn, facts, out = (v, facts, out) if o == "--connection" else (conn, v, out) if o == "--facts" else \
                (conn, facts, v)
        else:
            raise Fail(f"unknown argument {o}", 2)
    lines = [ln for ln in sys.stdin.read().splitlines() if ln.strip()]
    if not lines:
        raise Fail("no lfc-slot up JSON on stdin", 2)
    up = json.loads(lines[-1])
    if not OWNER.match(up.get("name") or ""):
        raise Fail("the up JSON has no database name", 2)
    if facts:
        if not os.access(facts, os.R_OK):
            raise Fail(f"no facts file {facts}", 2)
        facts = str(Path(facts).resolve())
    c = json.dumps(contract(up, from_env(up["name"]), conn, facts), separators=(",", ":"))
    if not out:
        if not conn:
            raise Fail("without --connection the contract holds the password: give --out <file>", 2)
        print(c)
        return 0
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(c + "\n")
    os.chmod(out, 0o600)
    print(out)
    return 0


def main(cmd: str, argv: list[str]) -> int:
    try:
        if cmd == "sql":
            return slot_sql(argv)
        if cmd == "source":
            return slot_source(argv)
        print(__doc__.strip(), file=sys.stderr)
        return 2
    except Fail as x:
        if x.msg:
            print(f"slot-{cmd}: {x.msg}", file=sys.stderr)
        return x.rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "", sys.argv[2:]))
