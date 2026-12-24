"""A source's queries at once: one cap a connection, shared by every caller in the process.

    from lfc_change_source import source_cap
    rows = source_cap.each(conn, tables, read_one)      # at most cap(conn) reads on that source at once
    source_cap.share(conn, 8)                            # what each of 8 jobs on that source may run at once

Several sources' snapshots run at once on one server (databases of one SQL Server instance, each a source), and a
table's read is one query on it: each() reads a source's tables in parallel, but every caller on the same connection
takes its slot from one semaphore, so the server never gets more than cap() queries from this process. A job
elsewhere (the jdbc notebook) has no slot here: share() splits the cap among the jobs started at once.

The key is the connection's name: two connections to one server keep a cap each.
"""
import threading
from concurrent.futures import ThreadPoolExecutor

DEFAULT = 8   # queries at once on a source unless limit(): a 2-vCPU SQL Server took 8 JDBC reads, not 192

_lock = threading.Lock()
_size: dict = {}
_slots: dict = {}


def limit(key: str, n: int) -> None:
    """Source key's cap: n queries at once (at least 1), for the callers that start after it."""
    with _lock:
        _size[key] = max(1, int(n))
        _slots[key] = threading.BoundedSemaphore(_size[key])


def cap(key: str) -> int:
    """Source key's cap: limit()'s, else DEFAULT."""
    with _lock:
        return _size.get(key, DEFAULT)


def _slot(key: str) -> threading.BoundedSemaphore:
    with _lock:
        if key not in _slots:
            _size.setdefault(key, DEFAULT)
            _slots[key] = threading.BoundedSemaphore(_size[key])
        return _slots[key]


def each(key: str, items, fn) -> list:
    """fn(item) for every item, each holding one of source key's slots while it runs (shared with every other caller
    on key); the results in items' order, every call ended before the first failure is raised. fn must not call
    each() on the same key (it would wait on its own slot)."""
    items = list(items)
    if not items:
        return []
    slot = _slot(key)

    def held(item):
        with slot:
            return fn(item)
    with ThreadPoolExecutor(min(cap(key), len(items))) as pool:
        futs = [pool.submit(held, i) for i in items]
    return [f.result() for f in futs]


def share(key: str, callers: int) -> int:
    """What each of callers run at once on source key may run: its cap split evenly, at least 1."""
    return max(1, cap(key) // max(1, int(callers)))
