"""relay: the files a source database writes on its host (a changefeed's, an export, a backup: lfc-slot files) copied
as they come into a Volume, through this machine, for a workspace that can't reach the host's object storage, or a
test that has none. The host lists them oldest first; each new one is fetched (a tar a batch) and put in that order,
so a later file (a changefeed's RESOLVED mark) never shows before an earlier one. A file is copied once, when first
listed: the writer finishes a file before it shows (CockroachDB's nodelocal writes it whole). Standard library only.

    from lfc_source_contract.slot import Slot
    from lfc_source_contract import relay
    r = relay.from_slot(Slot(host, name), "cf-run1", lambda path, data: api.upload(f"{volume_dir}/{path}", data))
    r.once()                                        # the files new since the last call: their paths
    stop = threading.Event(); threading.Thread(target=r.follow, args=(stop,), daemon=True).start()
"""
from __future__ import annotations

import io
import sys
import tarfile
import threading

BATCH_BYTES = 64 << 20   # a tar's files, at most (a bigger file goes alone)


class Relay:
    """ls() -> [(path, bytes, mtime ns)] oldest first; get(paths) -> a tar of them; put(path, data) writes one."""

    def __init__(self, ls, get, put, batch_bytes: int = BATCH_BYTES):
        self.ls, self.get, self.put, self.batch_bytes = ls, get, put, batch_bytes
        self.sent: set = set()
        self.files = self.bytes = 0
        self.last_error = ""

    def batches(self, new: list) -> list:
        out, cur, size = [], [], 0
        for path, n, _ in new:
            if cur and size + n > self.batch_bytes:
                out.append(cur)
                cur, size = [], 0
            cur.append(path)
            size += n
        return out + ([cur] if cur else [])

    def once(self) -> list:
        """The files listed and not copied yet, copied in the host's order: their paths."""
        new = [r for r in self.ls() if r[0] not in self.sent]
        done = []
        for paths in self.batches(new):
            with tarfile.open(fileobj=io.BytesIO(self.get(paths))) as tf:
                data = {m.name: tf.extractfile(m).read() for m in tf.getmembers() if m.isfile()}
            for p in paths:   # the listing's order, not the tar's
                if p not in data:
                    raise RuntimeError(f"relay: {p} not in the host's tar")
                self.put(p, data[p])
                self.sent.add(p)
                self.files, self.bytes = self.files + 1, self.bytes + len(data[p])
                done.append(p)
        return done

    def follow(self, stop: threading.Event, every_s: float = 5, log=None, then=None) -> None:
        """once() every every_s until stop is set, then a last once(); then(paths): what to do with each pass's new
        files (land them); a failed pass is said (last_error) and tried again the next time."""
        say = log or (lambda m: print(m, file=sys.stderr, flush=True))
        while True:
            last = stop.is_set()
            try:
                got = self.once()
                if then and got:
                    then(got)
                self.last_error = ""
            except Exception as x:  # noqa: BLE001 -- the next pass tries again (ssh, the Files API)
                self.last_error = f"{type(x).__name__}: {str(x)[:300]}"
                say(f"relay: {self.last_error}")
            if last:
                return
            stop.wait(every_s)


def from_slot(slot, folder: str, put, batch_bytes: int = BATCH_BYTES) -> Relay:
    """A Relay of a slot database's folder (lfc-slot files <name> ls|get <folder>)."""
    return Relay(lambda: slot.files_ls(folder), lambda paths: slot.files_get(folder, paths), put, batch_bytes)

