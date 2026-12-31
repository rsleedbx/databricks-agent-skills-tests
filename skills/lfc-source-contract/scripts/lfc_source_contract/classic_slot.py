"""classic_slot: a slot database on a workspace's classic cluster (lfc-source-classic runs it on the driver), from the
laptop or a notebook: Slot's words (up, sql, files) sent through one execution context to driver_slot on the driver,
not over ssh. The database writes its files into a Volume (in_volume), so a reader takes them there, with no relay.
Test and debug only, not a production deployment (why, and what production uses: lfc-source-classic's SKILL.md, "Test and debug only").

    with ClassicSlot(api, cluster_id, "cockroachdb") as s:
        s.sql("SELECT 1;")
        s.files_path("cdf-run")      # /Volumes/c/s/io/cockroachdb/cdf-run: where the changefeed's files are
"""
from __future__ import annotations

import base64
import os
import shlex
import subprocess
import threading

from lfc_source_contract.slot import WORD, Fail, Slot

DRIVER = "/local_disk0/lfc/bin/driver_slot.py"
KEEP = 200_000_000   # characters of a command's output kept (compute.Shell.run keeps the last keep)
HERE = os.path.dirname(os.path.abspath(__file__))


class ClassicSlot(Slot):
    """A Slot whose words run on a classic cluster's driver (driver_slot), through one execution context opened on
    enter (driver_slot put there first) and closed on exit. in_volume: its files folder is a Volume's."""

    in_volume = True

    def __init__(self, api, cluster_id: str, name: str, shell=None):
        if not WORD.match(name or ""):
            raise Fail(f"a database name is letters, digits, _ . -: {name}", 2)
        self.api, self.cid, self.name = api, cluster_id, name
        self.host, self.owner, self.admin_key = cluster_id, None, None
        self._shell, self.sh = shell, None
        self._lock = threading.Lock()   # one command at a time in the context

    def __enter__(self):
        if self.sh is None:
            if self._shell is None:
                from lfc_rest import compute
                self._shell = compute.Shell(self.api, self.cid)
            self.sh = self._shell.__enter__()
            with open(os.path.join(HERE, "driver_slot.py"), "rb") as f:
                src = base64.b64encode(f.read()).decode()
            self.sh.check(f"mkdir -p {os.path.dirname(DRIVER)} && echo {src} | base64 -d > {DRIVER}")
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        if self.sh is not None:
            try:
                self.sh.__exit__(None, None, None)
            finally:
                self.sh = None

    def run(self, words: list, stdin: str | None = None, capture: bool = True, waits=None) -> subprocess.CompletedProcess:
        """driver_slot's words on the driver, stdin given whole; the result as subprocess.run gives it."""
        for w in words:
            if not WORD.match(w):
                raise Fail(f"a word is letters, digits, _ . -: {w}", 2)
        if self.sh is None:
            self.__enter__()
        cmd = f"python3 {DRIVER} {' '.join(shlex.quote(w) for w in words)}"
        if stdin is not None:
            cmd = f"echo {base64.b64encode(stdin.encode()).decode()} | base64 -d | {cmd}"
        with self._lock:
            rc, out, err = self.sh.run(cmd, keep=KEEP)
        if len(out) >= KEEP:
            raise RuntimeError(f"slot {words[0]} {self.name}: its output reached {KEEP} characters and was cut")
        return subprocess.CompletedProcess(words, rc, out, err)

    def files_get(self, folder: str, paths: list) -> bytes:
        raise Fail(f"{self.name}: its files are in the Volume (files_path): read them there, no copy", 2)

    def container(self, cmd: str, admin_key: str, owner: str, detached: bool = False, root: bool = True) -> str:
        raise Fail(f"{self.name}: no container on a classic cluster (the database runs on the driver)", 2)
