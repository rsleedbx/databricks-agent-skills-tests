"""combine: silver's one rule (docs/design-no-full-refresh.md): a table's current rows are its snapshot table's rows at
the snapshot's position and each key's last change after it from the change log, deletes dropped. Every reader of a
table's rows (a view, a build, a check) calls this, so every silver cell gives the same table. The change source
(lfc-change-source) gives only its changes; the snapshot is a Delta table of its own (layer 3).

    from lfc_log_silver import combine
    combine.current_sql(src, "SELECT * FROM `<catalog>`.`snap`.`orders`", Position("lsn", "29565568"))
"""
from __future__ import annotations


def current_sql(src, snapshot_sql: str | None = None, position=None, to=None) -> str:
    """The table's current rows (its columns, _op upsert): with no snapshot, from the log alone (src.snapshot_sql, a
    log that starts with the table); else the snapshot's rows at `position` (None: before every change) and each key's
    last change after it, up to `to` (None: the newest). A keyless source silver can't key (no before images): the
    snapshot's rows and its inserts after `position`, as silver appends them."""
    from lfc_change_source.by_row import keyed
    from lfc_change_source.contract import (
        DELETE,
        OP,
        UPSERT,
        quote,
    )
    src = keyed(src)   # as silver keys it (silver.keyed): a keyless table with before images by its whole row
    if not snapshot_sql:   # the version bound: up to `to`, as the side table's seed is (a build's rows and seen keys agree)
        return src.snapshot_sql(to) if getattr(src, "by_version", False) else src.snapshot_sql()
    cols = ", ".join(quote(c) for c in src.columns)
    typed = ", ".join(f"CAST({quote(c)} AS {t}) AS {quote(c)}" for c, t in src.columns.items())   # as the source types it
    if not src.keys:   # keyless, no before images: silver appends its inserts (silver.append_build_sql)
        return (f"SELECT {typed}, '{UPSERT}' AS {OP} FROM ({snapshot_sql}) UNION ALL SELECT {cols}, '{UPSERT}' AS {OP} "
                f"FROM (SELECT DISTINCT {cols}, _seq, _event FROM ({src.inserts_sql(position, to)}))")
    return f"SELECT {cols}, {OP} FROM ({last_sql(src, snapshot_sql, position, to)}) WHERE {OP} <> '{DELETE}'"


def versions_sql(src, snapshot_sql: str | None = None, position=None, to=None) -> str:
    """The keyed source's rows as they were at each change (its columns, _op, _seq): the snapshot's rows at `position`
    (an upsert, before every change when None), then each change after it up to `to`, a delete kept. With no snapshot,
    the changes alone. last_sql keeps each key's last of these; fk derives its cascades from them."""
    from lfc_change_source.cdc_log import TEXT
    from lfc_change_source.contract import OP, SEQ, UPSERT, quote
    cols = ", ".join(quote(c) for c in src.columns)
    changes = f"SELECT {cols}, {OP}, {SEQ} FROM ({src.changes_sql(position, to)})"
    if not snapshot_sql:
        return changes
    typed = ", ".join(f"CAST({quote(c)} AS {t}) AS {quote(c)}" for c, t in src.columns.items())
    v = src.position_sql(position) if position is not None else ("''" if src.seq in TEXT else "-1")
    return (f"SELECT {typed}, '{UPSERT}' AS {OP}, named_struct('v', {v}, 'o', 0) AS {SEQ} FROM ({snapshot_sql}) "
            f"UNION ALL {changes}")


def last_sql(src, snapshot_sql: str, position=None, to=None) -> str:
    """Each key's last row of a keyed source (its columns, _op, _seq): the snapshot's row at `position` (an upsert)
    or its last change after it up to `to`, a delete kept (current_sql drops them; a patch deletes by them)."""
    from lfc_change_source.contract import last_change_sql
    return last_change_sql(versions_sql(src, snapshot_sql, position, to), src.keys)
