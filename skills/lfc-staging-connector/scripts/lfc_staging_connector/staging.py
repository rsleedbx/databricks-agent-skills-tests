"""staging: many gateways' staging folders read as one table per table name, every tenant's rows in it with a tenant
column in the key (the n:1 mapping of docs/design-lfc-n1.md), in plain Python: no Spark, files read through the
local path (/Volumes on Databricks compute, a folder in tests). The community connector (connector.py) is a thin layer
over it; this module is what's tested.

Layout read (lfc_change_source.gateway_staging's):

  <root>/metadata/table_schemas/<table id>/target_schema.<n>.json   a table's columns by id (the largest n is current)
  <root>/metadata/snapshot/table_tokens/<table id>.json             a snapshot's state (FINISHED), folder and startCursor
  <root>/snapshot/<table id>/<snapshot time>/*.parquet              the snapshot, columns by id, __sequence
  <root>/cdc/<segment>/<n>                                          JSON lines, one change each, every table's

A member is one tenant's table in one gateway. Its offset is the change file it reads next (segment, file: re-read,
as the gateway may still be writing it) and the newest cursor it has given (seq): a change is given once, when its
cursor is past the member's seq. A member's first read gives its finished snapshot (upserts at the snapshot's position),
then the changes after that position.

    st = StagingSet(["/Volumes/c/s/__databricks_ingestion_gateway_staging_data-g1/g1"])
    st.list_tables()                       # ["account", "orders"]
    st.columns("orders")                   # [("tenant", "STRING"), ("id", "INT"), ..., ("_seq", "STRING")]
    rows, offset = st.read("orders", None, limit=10000)
    gone, d_offset = st.read("orders", None, deletes=True)
"""
from __future__ import annotations

import datetime
import decimal
import json
import os
import re
from dataclasses import dataclass

from lfc_change_source.gateway_staging import parse_schema
from lfc_medallion.coltypes import widest

TENANT, CURSOR = "tenant", "_seq"          # the columns added to every table (both renamable)
STAGING_VOLUME = "__databricks_ingestion_gateway_staging_data-"   # a gateway's staging volume: <prefix><gateway id>
TENANT_FROM = ("schema", "catalog", "catalog.schema")
_SCHEMA_FILE = re.compile(r"^target_schema\.(\d+)\.json$")


class StagingError(ValueError):
    """A staging folder, table or option this reader can't serve, with what to do."""


@dataclass
class Member:
    tenant: str        # the value of the tenant column
    root: str          # the gateway's staging folder
    entry: dict        # parse_schema's entry: id, columns [(name, SQL type, column id)], keys

    @property
    def key(self) -> str:
        """The member's name in an offset: its gateway's folder and tenant."""
        return f"{self.root}|{self.tenant}"


def roots_in(schema_path: str) -> list:
    """Every gateway staging folder under a staging schema's path (/Volumes/<catalog>/<schema>): each volume named
    __databricks_ingestion_gateway_staging_data-<gateway id>, its folder <gateway id>."""
    out = []
    for v in sorted(os.listdir(schema_path)):
        if v.startswith(STAGING_VOLUME):
            gid = v[len(STAGING_VOLUME):]
            root = os.path.join(schema_path, v, gid)
            if os.path.isdir(root):
                out.append(root)
    return out


def _cursor_order(seq: str, delete: bool) -> str:
    """The cursor column's value and a member's read position: the gateway's cursor (text of fixed width, so it sorts
    in commit order: gateway_staging), then 0 for a delete and 1 otherwise, so a DELETE and an INSERT at one cursor
    (a replacement) apply delete first and both are read."""
    return f"{seq}-{0 if delete else 1}"


def _after_snapshot(pos: str) -> str:
    """The read position of a snapshot consistent at cursor pos: past both changes a cursor can hold, as the
    snapshot has them."""
    return f"{pos}-2"


def _json_value(v):
    """A snapshot value as the change files give it (JSON-compatible: decimals and timestamps as text)."""
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, datetime.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, datetime.date):
        return v.isoformat()
    return v


def _num(name: str) -> tuple:
    """A segment or file name's sort key: numeric names in numeric order, others after them by name."""
    return (0, int(name), "") if name.isdigit() else (1, 0, name)


class StagingSet:
    """Gateways' staging folders as tables by name. roots: the folders; tenant_from: which part of a table's name is
    its tenant (schema, catalog, or catalog.schema); database: only tables of this catalog; tenants, tables: only
    these; tenant_column, cursor_column: the added columns' names."""

    def __init__(self, roots, tenant_from: str = "schema", database: str | None = None, tenants=None, tables=None,
                 tenant_column: str = TENANT, cursor_column: str = CURSOR):
        if tenant_from not in TENANT_FROM:
            raise StagingError(f"tenant_from {tenant_from!r}: one of {', '.join(TENANT_FROM)}")
        self.roots = [r.rstrip("/") for r in roots]
        if not self.roots:
            raise StagingError("no staging folders: give staging_roots, or staging_schema with the gateways' volumes")
        self.tenant_from, self.database = tenant_from, database
        self.tenants = set(tenants) if tenants else None
        self.tables = set(tables) if tables else None
        self.tenant_column, self.cursor_column = tenant_column, cursor_column
        self._members = None

    # ---- tables -------------------------------------------------------------------------------------------------
    def _schemas(self, root: str) -> dict:
        """One gateway's current schema files: {(catalog, schema, table): entry}."""
        base = os.path.join(root, "metadata", "table_schemas")
        if not os.path.isdir(base):
            if os.path.isdir(os.path.join(root, "metadata", "general_table_schemas")):
                raise StagingError(f"{root}: staging laid out by name (table ids off), which this reader doesn't read")
            return {}     # nothing staged yet
        gm = os.path.join(root, "metadata", "general_metadata.json")
        if os.path.isfile(gm):
            with open(gm) as fh:
                if json.load(fh).get("partialRowUpdateEnabled"):
                    raise StagingError(f"{root}: the gateway writes partial row updates (partialRowUpdateEnabled), so "
                                       "an update's missing columns would overwrite stored values with null; this "
                                       "reader needs whole rows")
        out = {}
        for tid in sorted(os.listdir(base)):
            files = [(int(m.group(1)), f) for f in os.listdir(os.path.join(base, tid)) if (m := _SCHEMA_FILE.match(f))]
            if files:
                with open(os.path.join(base, tid, max(files)[1])) as fh:
                    out.update(parse_schema(fh.read()))
        return out

    def _tenant(self, catalog: str, schema: str) -> str:
        return {"schema": schema, "catalog": catalog}.get(self.tenant_from, f"{catalog}.{schema}")

    def members(self) -> dict:
        """{table name: [Member]}: every tenant's table in every gateway (read once)."""
        if self._members is None:
            out: dict = {}
            seen: dict = {}
            for root in self.roots:
                for (cat, sch, tbl), e in self._schemas(root).items():
                    if self.database and cat != self.database:
                        continue
                    if self.tables and tbl not in self.tables:
                        continue
                    t = self._tenant(cat, sch)
                    if self.tenants and t not in self.tenants:
                        continue
                    if (tbl, t) in seen:
                        raise StagingError(f"table {tbl} of tenant {t} is staged by two gateways ({seen[(tbl, t)]}, "
                                           f"{root}): give each tenant's tables to one gateway")
                    seen[(tbl, t)] = root
                    out.setdefault(tbl, []).append(Member(t, root, e))
            self._members = {k: sorted(v, key=lambda m: m.tenant) for k, v in sorted(out.items())}
        return self._members

    def list_tables(self) -> list:
        return list(self.members())

    def _of(self, table: str) -> list:
        ms = self.members().get(table)
        if not ms:
            raise StagingError(f"table {table!r} isn't staged by any of the gateways (tables: "
                               f"{', '.join(self.list_tables()) or 'none yet'})")
        return ms

    def tenants_of(self, table: str) -> list:
        """The tenants that have the table (a table only some tenants have is one table; the rest give no rows)."""
        return [m.tenant for m in self._of(table)]

    def keys(self, table: str) -> list:
        """The tenant column, then the table's primary key (the same in every tenant)."""
        ms = self._of(table)
        keys = {tuple(m.entry["keys"]) for m in ms}
        if len(keys) > 1:
            raise StagingError(f"table {table}: tenants' primary keys differ ({'; '.join(sorted(map(str, keys)))})")
        k = list(keys.pop())
        if not k:
            raise StagingError(f"table {table} has no primary key: AUTO CDC needs one; keep it on the merge route")
        return [self.tenant_column] + k

    def columns(self, table: str) -> list:
        """[(name, SQL type)]: the tenant column, every tenant's columns (in first-seen order, each column's widest
        type across tenants: lfc_medallion.coltypes.widest), then the cursor column."""
        types: dict = {}
        for m in self._of(table):
            for name, t, _ in m.entry["columns"]:
                types.setdefault(name, []).append(t)
        for c in (self.tenant_column, self.cursor_column):
            if c in types:
                raise StagingError(f"table {table} has a column named {c}: name the added column otherwise "
                                   f"({'tenant_column' if c == self.tenant_column else 'cursor_column'})")
        return ([(self.tenant_column, "STRING")] + [(n, widest(ts)) for n, ts in types.items()]
                + [(self.cursor_column, "STRING")])

    # ---- reads --------------------------------------------------------------------------------------------------
    def snapshot(self, m: Member) -> tuple | None:
        """(folder, position) of the member's finished snapshot, or None while there's none: the gateway's table token
        (metadata/snapshot/table_tokens/<table id>.json) with state FINISHED names it (jobRequestTimestamp, the
        folder) and where its changes start (startCursor; else the largest __sequence in its files, else ""). A
        snapshot folder without a finished token may still be being written, so it isn't read. A finished token
        whose folder holds no data file is an empty snapshot."""
        tok = os.path.join(m.root, "metadata", "snapshot", "table_tokens", f"{m.entry['id']}.json")
        if not os.path.isfile(tok):
            return None
        with open(tok) as fh:
            t = json.load(fh)
        if t.get("state") != "FINISHED" or t.get("jobRequestTimestamp") is None:
            return None
        folder = os.path.join(m.root, "snapshot", m.entry["id"], str(t["jobRequestTimestamp"]))
        pos = (t.get("startCursor") or {}).get("sequence") or ""
        if not pos and os.path.isdir(folder):
            pos = max((r.get("__sequence") or "" for r in self._parquet_rows(folder, ["__sequence"])), default="")
        if not pos:
            raise StagingError(f"{m.root}: the finished snapshot of {m.entry['id']} ({m.tenant}) has no position "
                               "(no startCursor in its table token, no __sequence in its rows), so the changes before "
                               "it can't be told from those after it")
        return folder, pos

    @staticmethod
    def _parquet_rows(folder: str, columns=None):
        import pyarrow.parquet as pq   # on Databricks compute; tests: uv run --with pyarrow
        if not os.path.isdir(folder):
            return
        for f in sorted(os.listdir(folder)):
            if f.endswith(".parquet"):
                yield from pq.read_table(os.path.join(folder, f), columns=columns).to_pylist()

    def _row(self, m: Member, data: dict, seq: str, delete: bool) -> dict:
        """A change's or snapshot row's values by column name, with the tenant and cursor columns. Columns are matched
        by column id with the current schema file's names: an id keeps its column across schema versions (a rename
        keeps it), a dropped column's values are left out, and a change from before a column was added has none for
        it (null, the state then; changes apply in cursor order, so it can't overwrite a later value)."""
        row = {self.tenant_column: m.tenant}
        for name, _, cid in m.entry["columns"]:
            if cid in data:
                row[name] = _json_value(data[cid])
        row[self.cursor_column] = _cursor_order(seq, delete)
        return row

    def _files(self, root: str, start: tuple | None):
        """A gateway's change files from (segment, file) on, in order: (segment, file, path)."""
        base = os.path.join(root, "cdc")
        if not os.path.isdir(base):
            return
        for seg in sorted(os.listdir(base), key=_num):
            if start and _num(seg) < _num(start[0]):
                continue
            d = os.path.join(base, seg)
            if not os.path.isdir(d):
                continue
            for f in sorted(os.listdir(d), key=_num):
                if start and seg == start[0] and _num(f) < _num(start[1]):
                    continue
                yield seg, f, os.path.join(d, f)

    @staticmethod
    def _lines(path: str):
        """A change file's records; a line that doesn't parse (the gateway still writing it) ends the file."""
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    return

    def read(self, table: str, offset: dict | None, deletes: bool = False, limit: int | None = None) -> tuple:
        """(rows, offset): the table's rows after the offset across its tenants. deletes=False: snapshots and
        inserts and updates (upserts); deletes=True: the deleted rows (keys and cursor). limit: stop after about this
        many rows, at a member's snapshot or a change file's end. The same offset back means nothing new."""
        ms = self._of(table)
        state = {k: dict(v) for k, v in ((offset or {}).get("m") or {}).items()}
        rows: list = []

        def full():
            return limit is not None and len(rows) >= limit

        ready = []      # members whose snapshot position is known: their changes are read
        for m in ms:
            s = state.get(m.key)
            if s is None:
                if full():
                    continue
                snap = self.snapshot(m)
                if snap is None:
                    continue           # no finished snapshot yet: nothing of it until there is
                folder, pos = snap
                if not deletes:
                    for r in self._parquet_rows(folder):
                        rows.append(self._row(m, r, pos, False))
                s = state[m.key] = {"snap": os.path.basename(folder), "seq": _after_snapshot(pos), "seg": None,
                                    "file": None}
            ready.append(m)

        by_root: dict = {}
        for m in ready:
            by_root.setdefault(m.root, []).append(m)
        for root, group in by_root.items():
            if full():
                break
            starts = [state[m.key] for m in group]
            # from the earliest file any member still needs (a member never read starts at the first file)
            start = None if any(s["seg"] is None for s in starts) else min(
                ((s["seg"], s["file"]) for s in starts), key=lambda p: (_num(p[0]), _num(p[1])))
            by_id = {m.entry["id"]: m for m in group}
            for seg, f, path in self._files(root, start):
                for rec in self._lines(path):
                    m = by_id.get((rec.get("table_id") or {}).get("uoid"))
                    if m is None:
                        continue
                    s = state[m.key]
                    seq = (rec.get("cursor") or {}).get("sequence") or ""
                    is_del = rec.get("operation") == "DELETE"
                    at = _cursor_order(seq, is_del)
                    if at <= s["seq"]:
                        continue
                    if is_del == deletes:
                        rows.append(self._row(m, rec.get("data") or {}, seq, is_del))
                    s["seq"] = at
                for m in group:      # every member of the gateway has read up to this file
                    state[m.key]["seg"], state[m.key]["file"] = seg, f
                if full():
                    break
        return rows, {"m": dict(sorted(state.items()))}


def pipeline_spec(connection: str, tables: list, catalog: str | None = None, schema: str | None = None,
                  scd_type: str = "SCD_TYPE_1") -> dict:
    """The community framework's pipeline spec for these tables: one object (one AUTO CDC flow) a table name."""
    objs = []
    for t in tables:
        o = {"source_table": t, "table_configuration": {"scd_type": scd_type}}
        if catalog:
            o["destination_catalog"] = catalog
        if schema:
            o["destination_schema"] = schema
        objs.append({"table": o})
    return {"connection_name": connection, "objects": objs}
