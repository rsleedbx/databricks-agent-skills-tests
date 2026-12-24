"""relay: the files a source database writes on its host (a changefeed's, an export, a backup: lfc-slot files) copied
as they come into a Volume, through this machine, for a workspace that can't reach the host's object storage, or a
test that has none. The host lists them oldest first; each new one is fetched (a tar a batch) and put in that order
within its top-level folder (a lane: a table's changefeed, an export), so a later file there (a changefeed's RESOLVED
mark) never shows before an earlier one; each pass copies every lane's next batch at once (lanes in parallel), then
hands the pass's files on together (one landing a pass), so a big export doesn't hold back the changes. A file is copied once, when first listed: the writer finishes a file before it shows (CockroachDB's nodelocal
writes it whole). Standard library only.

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
import time

BATCH_BYTES = 16 << 20   # a lane's tar a pass, at most (a bigger file goes alone): a big lane can't hold a pass long
LANES = 8                # lanes copied at once


class Relay:
    """ls() -> [(path, bytes, mtime ns)] oldest first; get(paths) -> a tar of them; put(path, data) writes one."""

    def __init__(self, ls, get, put, batch_bytes: int = BATCH_BYTES, lane=None):
        self.ls, self.get, self.put, self.batch_bytes = ls, get, put, batch_bytes
        # lane(path): the lane a file is in, its order kept within it (default: its top-level folder)
        self.lane = lane or (lambda p: p.split("/", 1)[0])
        self.sent: set = set()
        self.backlog = 0
        self._lock = threading.Lock()   # lanes copy at once
        self.lanes: dict = {}   # {lane: {"files", "bytes", "get_s", "put_s"}}: what each top-level folder cost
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

    def once(self, then=None) -> list:
        """The files listed and not copied yet: a batch from each lane (top-level folder), the lanes at once, each
        lane's in the host's order; then(paths) once with the pass's files (land them together). Their paths;
        self.backlog: files still left."""
        new = [r for r in self.ls() if r[0] not in self.sent]
        lanes: dict = {}
        for r in new:
            lanes.setdefault(self.lane(r[0]), []).append(r)
        firsts = [self.batches(rs)[0] for rs in lanes.values()]
        self.backlog = len(new) - sum(len(b) for b in firsts)
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(min(LANES, len(firsts) or 1)) as pool:
            done = [p for got in pool.map(self._copy, firsts) for p in got]
        if then and done:
            then(done)
        return done

    def _copy(self, paths: list) -> list:
        done = []
        if paths:
            t0 = time.time()
            with tarfile.open(fileobj=io.BytesIO(self.get(paths))) as tf:
                data = {m.name: tf.extractfile(m).read() for m in tf.getmembers() if m.isfile()}
            got_s = time.time() - t0
            lane = self.lane(paths[0])
            with self._lock:
                st = self.lanes.setdefault(lane, {"files": 0, "bytes": 0, "get_s": 0.0, "put_s": 0.0})
                st["get_s"] += got_s
            for p in paths:   # the listing's order, not the tar's
                if p not in data:
                    raise RuntimeError(f"relay: {p} not in the host's tar")
                t1 = time.time()
                self.put(p, data[p])
                with self._lock:
                    self.sent.add(p)
                    self.files, self.bytes = self.files + 1, self.bytes + len(data[p])
                    st["files"], st["bytes"], st["put_s"] = st["files"] + 1, st["bytes"] + len(data[p]), \
                        st["put_s"] + time.time() - t1
                done.append(p)
        return done

    def follow(self, stop: threading.Event, every_s: float = 5, log=None, then=None) -> None:
        """once() every every_s until stop is set, then a last once(); then(paths): what to do with each batch of new
        files (land them); with a backlog the next pass starts at once; a failed pass is said (last_error) and tried
        again the next time."""
        say = log or (lambda m: print(m, file=sys.stderr, flush=True))
        while True:
            last = stop.is_set()
            try:
                self.once(then)
                self.last_error = ""
                if self.backlog and not last:
                    continue
            except Exception as x:  # noqa: BLE001 -- the next pass tries again (ssh, the Files API)
                self.last_error = f"{type(x).__name__}: {str(x)[:300]}"
                say(f"relay: {self.last_error}")
            if last:
                return
            stop.wait(every_s)


def stats(lanes: dict, which) -> dict:
    """The relay's cost for the lanes which(lane) picks: files, bytes, seconds getting them off the host (ssh, a tar
    a batch) and putting them (the Files API, a file at a time), summed over the lanes (they run at once, so the
    seconds are work, not wall time), and MB/s of each."""
    pick = [v for k, v in lanes.items() if which(k)]
    out = {k: sum(v[k] for v in pick) for k in ("files", "bytes", "get_s", "put_s")}
    mb = out["bytes"] / 1e6
    out.update(get_mb_s=round(mb / out["get_s"], 2) if out["get_s"] else None,
               put_mb_s=round(mb / out["put_s"], 2) if out["put_s"] else None)
    out["get_s"], out["put_s"] = round(out["get_s"], 1), round(out["put_s"], 1)
    return out


def from_slot(slot, folder: str, put, batch_bytes: int = BATCH_BYTES, lane=None) -> Relay:
    """A Relay of a slot database's folder (lfc-slot files <name> ls|get <folder>); lane: as Relay takes it. A slot
    whose files are in a Volume already (in_volume: classic_slot.ClassicSlot): in_place, put never called."""
    if getattr(slot, "in_volume", False):
        return in_place(lambda: slot.files_ls(folder), batch_bytes, lane)
    return Relay(lambda: slot.files_ls(folder), lambda paths: slot.files_get(folder, paths), put, batch_bytes, lane)


class InPlace(Relay):
    """A Relay of files the source writes where the reader reads them (a Volume): each pass's new files, in the
    same lanes, batches and order, handed on with nothing copied (get_s and put_s stay 0)."""

    def __init__(self, ls, batch_bytes: int = BATCH_BYTES, lane=None):
        self._sizes: dict = {}

        def listed():   # each listing's sizes kept, for the lanes' bytes
            got = ls()
            self._sizes.update((p, n) for p, n, _ in got)
            return got
        super().__init__(listed, None, None, batch_bytes, lane)

    def _copy(self, paths: list) -> list:
        if paths:
            with self._lock:
                st = self.lanes.setdefault(self.lane(paths[0]), {"files": 0, "bytes": 0, "get_s": 0.0, "put_s": 0.0})
                for p in paths:
                    n = self._sizes.get(p, 0)
                    self.sent.add(p)
                    self.files, self.bytes = self.files + 1, self.bytes + n
                    st["files"], st["bytes"] = st["files"] + 1, st["bytes"] + n
        return list(paths)


def in_place(ls, batch_bytes: int = BATCH_BYTES, lane=None) -> InPlace:
    """An InPlace relay of the lister ls() -> [(path, bytes, mtime ns)] oldest first."""
    return InPlace(ls, batch_bytes, lane)

