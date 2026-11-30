"""by_row: a keyless table as a change source keyed by its whole row, so silver keeps it like any keyed table (a view,
a MERGE, a checkpoint) instead of appending its inserts. Its log's update and delete events must carry the row before
the change (`before`: PostgreSQL's REPLICA IDENTITY FULL, CockroachDB's include.diff): an update is then its old row
deleted and its new row upserted (rows_sql), and each row's last change is its state.

Rows are compared NULL-safe (silver's MERGE matches with <=>, and a window's PARTITION BY puts NULLs together). The
table is kept as a set: rows the source holds twice are one row here, and a delete of one of them deletes that row.

    from lfc_change_source import by_row
    src = by_row.keyed(CdcLog(..., keys=[], before=True))   # a ByRow; a table with a key, or no before images: as it is
"""
from __future__ import annotations

from .contract import log_snapshot_sql


class ByRow:
    whole_row = True     # its key is every column: no history (a row's versions are rows of their own)
    shareable = False    # a shared group matches the key the landing stored, which a keyless event doesn't have

    def __init__(self, src):
        if src.keys:
            raise ValueError(f"ByRow: {src.destination} has a key ({', '.join(src.keys)})")
        self.src = src
        self.keys = list(src.columns)

    def __getattr__(self, name):   # columns, seq, destination, fq, position_sql, watermark, stats, ...: the source's
        return getattr(self.src, name)

    def changes_sql(self, after, to) -> str:
        """Its events after `after` up to `to` as changes of whole rows (the source's rows_sql)."""
        return self.src.rows_sql(after, to)

    def snapshot_sql(self, at=None) -> str:
        """The table as of `at` from the log alone: each row's last change, deletes dropped."""
        return log_snapshot_sql(self, at)


def keyed(src):
    """A source silver can key: the source itself when it has a key (or is a ByRow already), a ByRow for a keyless one
    whose log carries before images, else the source as it is (keyless: silver appends its inserts)."""
    if src.keys or getattr(src, "whole_row", False) or not getattr(src, "before", False):
        return src
    return ByRow(src)
