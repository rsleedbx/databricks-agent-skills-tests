"""gateway_log: a Lakeflow Connect gateway's table in the shared change log, after land.gateway copied its change
files there: read as a Debezium change log (cdc_log), with the columns by id from the gateway's schema files and the
gateway's cursor as the position (gateway_cursor, compared as text). The same log holds Debezium's events, so every
transport is read one way.

    from lfc_change_source import gateway_staging as gs, gateway_log
    entry = gs.schemas(spark, root)[("db", "lob_001", "account")]
    src = gateway_log.from_gateway("lob_001", "`<catalog>`.`ctl`.`cdc_log`", entry, "db.lob_001.account")
"""
from __future__ import annotations

from .cdc_log import SLICED, CdcLog
from .contract import Position, quote


class GatewayLog(CdcLog):
    """A CdcLog whose positions are the gateway's cursor and whose columns come from the event's data by id."""
    ROW = "value:data"

    def stored_key_values(self, col: str = "k") -> dict:
        """The key land.gateway_key_sql filled in: a JSON array of each key column's value as text, in key order."""
        # try_variant_get: a VARIANT's array element by path (parse_json(k)[i] is refused on a VARIANT in SQL), NULL
        # when it doesn't cast: a shared table holds other tables' keys too, by place as well (another type at i), and
        # a planner may read them before the destination filter drops them (a strict cast fails the read)
        return {c: f"try_variant_get(parse_json({col}), '$[{i}]', '{self.columns[c]}')" for i, c in enumerate(self.keys)}


SLICED.add(GatewayLog)   # its events are a landed log's rows: a round slice holds them as it holds Debezium's


def from_gateway(name: str, log: str, entry: dict, destination: str) -> "GatewayLog":
    """A gateway's table in a landed change log (land.gateway): its columns from the event's data by column id
    (gateway_staging.schemas()'s entry), positions the gateway's cursor; .gateway: the entry's staging root ("": not
    given)."""
    cols = {c: t for c, t, _ in entry["columns"]}
    exprs = {c: f"value:data.{quote(cid)}::{t} AS {quote(c)}" for c, t, cid in entry["columns"]}
    g = GatewayLog(name, log, destination.split(".")[-1], destination, list(entry["keys"]), cols,
                   seq="gateway_cursor", exprs=exprs, capture=entry.get("capture", ""))
    g.alike = alike(entry)
    g.gateway = entry.get("gateway", "")
    return g


def alike(entry: dict) -> dict | None:
    """{column: its read by column number from the event's row alone}, the same text for every table with the same
    column numbers, so a table group's members (one table of each source, each its own table id in its column ids)
    read alike (GroupLog.of), and a stored row (value:data kept as one column, stored_values) reads it too; None
    when a column id isn't C<the table id without its T>_<column number>, as a gateway names them."""
    tid = str(entry.get("id") or "")
    if not tid.startswith("T"):
        return None
    out = {}
    for c, t, cid in entry["columns"]:
        head, _, n = str(cid).rpartition("_")
        if head != "C" + tid[1:] or not n.isdigit():
            return None
        # the one entry of the row whose id ends in _<n> (an id is C<uoid>_<n>: _1 doesn't end _11 or _21); try_cast:
        # another table's column <n> (a row the destination filter drops) is NULL, as the read by column id gives
        out[c] = (f"try_cast(try_element_at(map_values(map_filter(CAST(value:data AS MAP<STRING, VARIANT>), "
                  f"(k, v) -> endswith(k, '_{n}'))), 1) AS {t}) AS {quote(c)}")
    return out


def build(session, schema: str, snapshot: list, steps: list, columns: list[str], keys: list[str]):
    """The conformance scenario as a gateway's staging folder (gateway_staging.build), landed into a change log,
    read as a change log."""
    from . import gateway_staging as gs
    from . import land
    staged, positions, _ = gs.build(session, schema, snapshot, steps, columns, keys)
    cat, sch = schema.split(".", 1)
    log = f"{quote(cat)}.{quote(sch)}.{quote('lfc_change_source_landed')}"
    session.sql(f"DROP TABLE IF EXISTS {log}")
    land.ensure_log(session, log, cdf=True)
    land.gateway(session, staged.root, log, "conformance")
    src = from_gateway("conformance", log, staged.entry, "conformance.public.t")
    return src, [Position("gateway_cursor", p.value) for p in positions], staged.snapshot_sql()   # its snapshot, in staging
