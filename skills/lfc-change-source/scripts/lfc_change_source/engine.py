"""engine: run SQL on a SQL warehouse through the Statement Execution API, with the part of SparkSession consumers
use: sql(query, args=None).collect() -> rows read by name (r.version) or position (r[0]). So code written for a Spark
session (a change source's SQL, lfc-medallion's merge route, the conformance checks) runs on either.

    from lfc_change_source.engine import Warehouse
    wh = Warehouse("abc123")                 # the WorkspaceClient from the environment (a job: its own identity)
    wh.sql("SELECT 1 AS one").collect()[0].one
"""
from __future__ import annotations

import datetime as dt
import decimal
import json
import time

INTS = {"BYTE", "SHORT", "INT", "LONG"}
FLOATS = {"FLOAT", "DOUBLE"}
NESTED = {"MAP", "STRUCT", "ARRAY"}


INLINE_LIMIT = "Inline byte limit exceeded"   # the API's error past INLINE's 25 MiB


def _linked(chunk: dict, fetch=None) -> list:
    """An EXTERNAL_LINKS chunk's rows: each link's JSON array, fetched without the workspace's token (a presigned
    URL refuses one)."""
    import urllib.request
    fetch = fetch or (lambda url: urllib.request.urlopen(url, timeout=300).read())
    rows: list = []
    for link in chunk.get("external_links") or []:
        rows += json.loads(fetch(link["external_link"]))
    return rows


def _next_chunk(chunk: dict):
    """The next chunk's index: the chunk's own (INLINE), or its last link's (EXTERNAL_LINKS keeps it there)."""
    if chunk.get("next_chunk_index") is not None:
        return chunk["next_chunk_index"]
    links = chunk.get("external_links") or []
    return links[-1].get("next_chunk_index") if links else None


class Row(tuple):
    """A result row: a tuple with its columns by name too, like pyspark's Row."""
    __slots__ = ()
    _fields: tuple = ()

    def __getattr__(self, name):
        try:
            return self[type(self)._fields.index(name)]
        except ValueError:
            raise AttributeError(name) from None

    def asDict(self) -> dict:  # noqa: N802  (pyspark's name)
        return dict(zip(type(self)._fields, self))


def row_type(names: list[str]) -> type:
    return type("Row", (Row,), {"__slots__": (), "_fields": tuple(names)})


def value(text, type_name: str):
    """One value of a JSON_ARRAY result (text, or None) as Python, by its column type."""
    if text is None:
        return None
    if type_name in INTS:
        return int(text)
    if type_name in FLOATS:
        return float(text)
    if type_name == "DECIMAL":
        return decimal.Decimal(text)
    if type_name == "BOOLEAN":
        return text in (True, "true", "True")
    if type_name in ("TIMESTAMP", "TIMESTAMP_NTZ"):
        t = dt.datetime.fromisoformat(str(text).replace("Z", "+00:00").replace(" ", "T"))
        return t if t.tzinfo or type_name == "TIMESTAMP_NTZ" else t.replace(tzinfo=dt.timezone.utc)
    if type_name == "DATE":
        return dt.date.fromisoformat(str(text))
    if type_name in NESTED:
        return json.loads(text) if isinstance(text, str) else text
    return text


class _Result:
    def __init__(self, rows: list, statement_id: str | None = None):
        self._rows, self.statement_id = rows, statement_id   # the id: its phases in query history (route.phases)

    def collect(self) -> list:
        return list(self._rows)


class Warehouse:
    """sql() runs at once (a DDL or DML statement needs no collect, as on Spark), waits for the statement, reads
    every chunk, and raises RuntimeError with the error's class and message (so a caller's checks for
    CONCURRENT... or SCHEMA_NOT_FOUND work as on Spark)."""

    def __init__(self, warehouse_id: str, workspace=None, poll_s: float = 0.5):
        """workspace: an lfc_rest.Rest or a WorkspaceClient (none: the environment's login, a notebook's own)."""
        from ._rest import Rest
        self.id, self.w, self.poll_s = warehouse_id, workspace, poll_s
        self.api = Rest.of(workspace) if workspace is not None else Rest.connect()

    @classmethod
    def pick(cls, workspace=None, poll_s: float = 0.5) -> Warehouse:
        """A warehouse of the workspace's: a running one first, then a serverless one (no cluster start to wait for)."""
        from ._rest import Rest
        api = Rest.of(workspace) if workspace is not None else Rest.connect()
        whs = api.get("/api/2.0/sql/warehouses").get("warehouses") or []
        if not whs:
            raise RuntimeError("no SQL warehouse in this workspace")
        best = sorted(whs, key=lambda w: (w.get("state") != "RUNNING", not w.get("enable_serverless_compute")))[0]
        return cls(best["id"], workspace, poll_s)

    SIZES = {"2xs": "2X-Small", "xs": "X-Small", "s": "Small", "m": "Medium", "l": "Large"}

    @staticmethod
    def find(api, name: str) -> str | None:
        """The id of the workspace's SQL warehouse of this name, or None."""
        return next((w["id"] for w in api.get("/api/2.0/sql/warehouses").get("warehouses") or [] if w["name"] == name),
                    None)

    @classmethod
    def make(cls, api, name: str, size: str, remove_after: str, purpose: str) -> str:
        """A serverless SQL warehouse of a size (SIZES' key), one cluster, auto stop 5 minutes, tagged RemoveAfter and
        purpose, CAN_VIEW for users: its id."""
        w = api.post("/api/2.0/sql/warehouses", {
            "name": name, "cluster_size": cls.SIZES[size], "min_num_clusters": 1, "max_num_clusters": 1,
            "auto_stop_mins": 5, "enable_serverless_compute": True, "warehouse_type": "PRO",
            "tags": {"custom_tags": [{"key": "RemoveAfter", "value": remove_after}, {"key": "purpose", "value": purpose}]}})
        api.patch(f"/api/2.0/permissions/warehouses/{w['id']}",
                  {"access_control_list": [{"group_name": "users", "permission_level": "CAN_VIEW"}]})
        return w["id"]

    def state(self) -> str:
        """The warehouse's state (RUNNING, STOPPED, STARTING, ...): a stopped one costs its start first."""
        return self.api.get(f"/api/2.0/sql/warehouses/{self.id}").get("state") or ""

    def phases(self, statement_ids: list[str], wait_s: float = 30.0) -> dict:
        """{statement id: {compile_s, execute_s, queue_s, read_bytes, read_files}} from query history, once each
        statement's entry is final (it lags the statement by seconds); missing ones are left out."""
        out, todo, end = {}, list(dict.fromkeys(i for i in statement_ids if i)), time.time() + wait_s
        while todo and time.time() < end:
            for i in range(0, len(todo), 100):
                for q in self.api.pages("/api/2.0/sql/history/queries", "res", filter_by={"statement_ids": todo[i:i + 100]},
                                        include_metrics=True, max_results=100):
                    m = q.get("metrics")
                    if not q.get("is_final") or m is None:
                        continue
                    cs = m.get("query_compilation_start_timestamp")
                    queued = ((cs or 0) - (q.get("query_start_time_ms") or 0)) / 1e3
                    out[q["query_id"]] = {"compile_s": (m.get("compilation_time_ms") or 0) / 1e3,
                                          "execute_s": (m.get("execution_time_ms") or 0) / 1e3,
                                          "queue_s": max(0.0, queued) if cs else None,
                                          "read_bytes": m.get("read_bytes"), "read_files": m.get("read_files_count")}
            todo = [i for i in todo if i not in out]
            if todo:
                time.sleep(5)
        return out

    def _cancel(self, sid: str) -> None:
        """The statement cancelled, best effort: what raised is what the caller sees."""
        import contextlib
        with contextlib.suppress(Exception):
            self.api.post(f"/api/2.0/sql/statements/{sid}/cancel")

    def sql(self, query: str, args: dict | None = None, raw: bool = False, timeout_s: float | None = None,
            catalog: str | None = None, schema: str | None = None) -> _Result:
        """raw: each value as the API's text (None for NULL), not converted by its type. timeout_s: cancel it and raise
        RuntimeError when it is still running after that long (None: wait as long as it takes). catalog, schema: where
        unqualified names resolve (a materialized view's query names its tables bare)."""
        # off unless tracing.start(): a slow statement a span, a batch's counted on its span
        from . import tracing
        return tracing.statement(query, lambda: self._sql(query, args, raw, timeout_s, catalog, schema))

    def _sql(self, query, args, raw, timeout_s, catalog, schema) -> _Result:
        try:
            return self._run(query, args, raw, timeout_s, catalog, schema, "INLINE")
        except RuntimeError as e:   # past the inline limit (25 MiB): the same statement again, its result as links
            if INLINE_LIMIT not in str(e):
                raise
            return self._run(query, args, raw, timeout_s, catalog, schema, "EXTERNAL_LINKS")

    def _run(self, query, args, raw, timeout_s, catalog, schema, disposition) -> _Result:
        params = [{"name": k, "value": None if v is None else str(v)} for k, v in (args or {}).items()] or None
        # wait_timeout 10s: a short statement comes back in the POST (0.4 s, against 0.8 s submitted at once and
        # polled); a longer one is polled. Held well under the client's read timeout (60 s): a POST held past it was
        # retried, and a retried POST can start the statement again
        body = {"statement": query, "warehouse_id": self.id, "wait_timeout": "10s", "on_wait_timeout": "CONTINUE",
                "disposition": disposition, "format": "JSON_ARRAY", **({"parameters": params} if params else {}),
                **({"catalog": catalog} if catalog else {}), **({"schema": schema} if schema else {})}
        r = self.api.post("/api/2.0/sql/statements", body)
        sid, end = r.get("statement_id"), None if timeout_s is None else time.time() + timeout_s
        try:
            while (r.get("status") or {}).get("state") in ("PENDING", "RUNNING"):
                if end is not None and time.time() >= end:
                    raise TimeoutError(f"statement {sid} still {r['status']['state']} after {timeout_s:g} s")
                time.sleep(self.poll_s)
                r = self.api.get(f"/api/2.0/sql/statements/{sid}")
        except TimeoutError as e:   # cancelled like an interruption, raised as the statement's failure
            self._cancel(sid)
            raise RuntimeError(str(e)) from None
        except BaseException:   # interrupted or killed (SIGINT as KeyboardInterrupt): don't leave it running
            self._cancel(sid)
            raise
        st = r.get("status") or {}
        if st.get("state") != "SUCCEEDED":
            e = st.get("error") or {}
            raise RuntimeError(f"{e.get('error_code') or st.get('state')}: {e.get('message') or ''}")
        cols = ((r.get("manifest") or {}).get("schema") or {}).get("columns") or []
        names = [c.get("name") for c in cols]
        types = [c.get("type_name") or "STRING" for c in cols]
        make = row_type(names)
        chunk = r.get("result") or {}
        data = list(chunk.get("data_array") or []) + _linked(chunk)
        while _next_chunk(chunk) is not None:
            chunk = self.api.get(f"/api/2.0/sql/statements/{sid}/result/chunks/{_next_chunk(chunk)}")
            data += list(chunk.get("data_array") or []) + _linked(chunk)
        if raw:
            return _Result([make(row) for row in data], sid)
        return _Result([make(value(x, t) for x, t in zip(row, types)) for row in data], sid)
