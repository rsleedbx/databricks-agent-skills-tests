"""bronze_log: a lfc_bronze landing's change log rows as a change source. The landing writes each change of a tenant's
Lakeflow Connect bronze table (its change data feed) into the shared change log in the gateway log's shape: the row's
columns by name under value:data, and the position it wrote as value:cursor.sequence, text of kind bronze_version
(lpad(_commit_version, 20, '0') || o: the bronze table's Delta commit version, then 0 for a delete and 1 otherwise).
The columns are read by name, not by column id (the gateway's); everything else is GatewayLog's: a round on the version
bound, and a table group of such members (GatewayGroupLog) read alike.

    from lfc_change_source.bronze_log import from_bronze
    src = from_bronze("t002.account", "`<catalog>`.`ctl`.`cdc_log`", "t002.account", ["id"], {"id": "BIGINT", "v": "STRING"})

Keys: the landing stores them as a gateway's do (a JSON array of each key column's value as text, in key order), so
GatewayLog.stored_key_values reads them.
"""
from __future__ import annotations

from .cdc_log import SLICED
from .contract import quote
from .gateway_log import GatewayLog


class BronzeLog(GatewayLog):
    """A GatewayLog whose columns are read by name under value:data (the landing writes them as the bronze table names them)."""


SLICED.add(BronzeLog)   # its events are a landed log's rows: a round slice holds them as it holds a gateway's


def from_bronze(name: str, log: str, destination: str, keys: list[str], columns: dict) -> BronzeLog:
    """A tenant's bronze table in the landed change log: columns {name: SQL type} read from value:data by name, the keys
    (in key order), positions bronze_version."""
    # a BINARY column arrives as base64 text (the land's to_json writes binary so): decoded here
    exprs = {c: (f"unbase64(value:data.{quote(c)}::STRING) AS {quote(c)}" if t.upper() == "BINARY"
                 else f"value:data.{quote(c)}::{t} AS {quote(c)}") for c, t in columns.items()}
    return BronzeLog(name, log, destination.split(".")[-1], destination, list(keys), dict(columns),
                     seq="bronze_version", exprs=exprs)
