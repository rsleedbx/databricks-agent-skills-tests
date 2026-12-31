"""driver_slot: lfc-slot's words on a classic cluster's driver, for a database lfc-source-classic runs there: the same
up, sql and files words a source VM's lfc-slot answers (lfc_source_contract.slot.Slot sends them), read from the
database's slot record, /local_disk0/lfc/slots/<name>.json, that lfc_classic writes when it starts the database.
Test and debug only, not a production deployment (why, and what production uses: lfc-source-classic's SKILL.md, "Test and debug only").


    {"engine": "cockroachdb", "sql": ["/local_disk0/lfc/cockroachdb/cockroach", "sql", "--insecure", ...,
     "--format=tsv"], "database": "--database={}", "ready": "<bash: exit 0 when it answers>",
     "files": "/Volumes/c/s/io/cockroachdb", "login": {"host": "localhost", "port": 26257, "user": "root"}}

    python3 driver_slot.py up <engine> <name> [...]     the login as one JSON line (its password the record's
                                                         login.password_file's, a file on the driver; else "")
    python3 driver_slot.py sql <name> [database] [--wide] < statements
    python3 driver_slot.py files <name> path|ls|rm <folder>

files: a folder under the record's files, the folder the database writes into (a Volume's, its nodelocal://self/): no
get, as the files are in the Volume already. Standard library only: classic_slot.ClassicSlot puts this file on the
driver and runs it there.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys

HOME = os.environ.get("LFC_SLOT_HOME") or "/local_disk0/lfc/slots"   # the slot records (another: a test's)
FOLDER = re.compile(r"^[A-Za-z0-9_.-]+$")   # one level, as the VM's lfc-slot takes it


class Fail(Exception):
    pass


def record(name: str, home: str = HOME) -> dict:
    """The database's slot record."""
    path = os.path.join(home, f"{name}.json")
    if not os.path.isfile(path):
        raise Fail(f"no slot record {path}: start the database with python -m lfc_classic up")
    with open(path) as f:
        return json.load(f)


def login(rec: dict) -> dict:
    """The record's login with its password: its password_file's (a file only the driver has), else "" (none)."""
    got = dict(rec.get("login") or {})
    path = got.pop("password_file", "")
    password = ""
    if path:
        with open(path) as f:
            password = f.read().strip()
    return dict(got, password=password, engine=rec["engine"])


def folder_of(rec: dict, folder: str) -> str:
    if not FOLDER.match(folder or "") or folder in (".", ".."):
        raise Fail(f"bad folder: {folder} (letters, digits, _ . -, one level)")
    return os.path.join(rec["files"], folder)


def files_ls(d: str) -> list:
    """(path under d, bytes, mtime ns) of each regular file, oldest first, then by path (the VM's order)."""
    out = []
    for root, _, names in os.walk(d):
        for n in names:
            p = os.path.join(root, n)
            if os.path.isfile(p) and not os.path.islink(p):
                st = os.stat(p)
                out.append((st.st_mtime_ns, os.path.relpath(p, d).replace(os.sep, "/"), st.st_size))
    return [(r, n, m) for m, r, n in sorted(out)]


def main(argv: list, stdin=None, out=None, home: str | None = None) -> int:
    home = home or HOME
    stdin, out = stdin or sys.stdin, out or sys.stdout
    try:
        if not argv:
            raise Fail(__doc__.strip())
        cmd = argv[0]
        if cmd == "up":   # up <engine> <name> [--empty|--from x] [--over-limit]: running already, or refused
            if len(argv) < 3:
                raise Fail("up <engine> <name>")
            rec = record(argv[2], home)
            if rec.get("engine") != argv[1]:
                raise Fail(f"slot {argv[2]} is {rec.get('engine')}, not {argv[1]}")
            if subprocess.run(["bash", "-c", rec["ready"]], stdout=subprocess.DEVNULL).returncode:
                raise Fail(f"{argv[2]}: not answering: python -m lfc_classic up {argv[1]} starts it")
            out.write(json.dumps(login(rec)) + "\n")
            return 0
        if cmd == "sql":
            words = [w for w in argv[1:] if w != "--wide"]
            if not words:
                raise Fail("sql <name> [database]")
            rec = record(words[0], home)
            db = [rec["database"].format(words[1])] if len(words) > 1 and words[1] else []
            p = subprocess.run(rec["sql"] + db, input=stdin.read(), capture_output=True, text=True)
            out.write(p.stdout)
            sys.stderr.write(p.stderr)
            return p.returncode
        if cmd == "files":
            if len(argv) != 4:
                raise Fail("files <name> path|ls|rm <folder>")
            d = folder_of(record(argv[1], home), argv[3])
            if argv[2] == "path":
                os.makedirs(d, exist_ok=True)
                out.write(d + "\n")
            elif argv[2] == "ls":
                for r, n, m in files_ls(d) if os.path.isdir(d) else []:
                    out.write(f"{r}\t{n}\t{m}\n")
            elif argv[2] == "rm":
                if os.path.isdir(d):
                    shutil.rmtree(d)
                out.write(f"removed {argv[3]}\n")
            else:
                raise Fail(f"files {argv[2]}: path, ls or rm (no get: the files are in the Volume)")
            return 0
        raise Fail(f"{cmd}: up, sql or files")
    except Fail as x:
        sys.stderr.write(f"{x}\n")
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
