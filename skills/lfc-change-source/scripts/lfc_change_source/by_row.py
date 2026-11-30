"""by_row: a keyless table as a change source keyed by its whole row, so silver keeps it like any keyed table (a view,
a MERGE, a checkpoint) instead of appending its inserts. Its log's update and delete events must carry the row before
the change (`before`: PostgreSQL's REPLICA IDENTITY FULL, CockroachDB's include.diff): an update is then its old row
deleted and its new row upserted (rows_sql), and each row's last change is its state.

Rows are compared NULL-safe (silver's MERGE matches with <=>, and a window's PARTITION BY puts NULLs together). What
it gives up:
  - a set: rows the source holds twice are one row here, and a delete of one of them deletes that row;
  - every column is cast strictly, as a key is: a value its type can't hold fails the read (no drift recorded);
  - a before image must type to the row silver holds (the snapshot's, or an after image's): the same column_exprs
    read both, so a value the snapshot's read rounds or pads differently isn't found, and its old row stays;
  - an update or delete with no before image (one from before REPLICA IDENTITY FULL or diff was set) deletes nothing,
    nor does a TRUNCATE (an event with neither row): its rows stay;
  - two events of one row at one position (a CockroachDB changefeed's HLC is a transaction's) order a delete before
    an upsert, whatever order they had;
  - a table appended before its log had before images is rebuilt once to be kept by its whole row: lfc-log-silver
    flowthrough.step does (and checkpoints it only after); a runner that keeps it by MERGE as it is (planned) doesn't;
  - a before image from before a schema change reads the new shape as an old after image does (a column added since
    as its default, a retyped one cast), so a change that rewrote rows (a default other than the one recorded) misses.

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

    @property
    def keys(self) -> list:   # every column, as the source has them now
        return list(self.src.columns)

    def __getattr__(self, name):   # columns, seq, destination, fq, position_sql, watermark, stats, ...: the source's
        if name == "src":          # not set yet (a copy made without __init__): no lookup through it
            raise AttributeError(name)
        return getattr(self.src, name)

    def changes_sql(self, after, to) -> str:
        """Its events after `after` up to `to` as changes of whole rows (the source's rows_sql)."""
        return self.src.rows_sql(after, to)

    def snapshot_sql(self, at=None) -> str:
        """The table as of `at` from the log alone: each row's last change, deletes dropped."""
        return log_snapshot_sql(self, at)


UNKEYABLE = ("VARIANT", "MAP", "ARRAY", "STRUCT", "GEOMETRY", "GEOGRAPHY")   # types a window can't partition by nor <=> compare


def keyed(src):
    """A source silver can key: the source itself when it has a key (or is a ByRow already), a ByRow for a keyless one
    whose log carries before images, else the source as it is (keyless: silver appends its inserts). A source whose
    own class gives no rows_sql (one that adds changes of its own, as lfc-log-silver fk's) or with a column of a type
    in UNKEYABLE stays as it is."""
    if src.keys or getattr(src, "whole_row", False) or not getattr(src, "before", False):
        return src
    parts = [src] + [p for p in (getattr(src, "old", None), getattr(src, "new", None)) if p is not None]   # a Moved's
    if not all(callable(getattr(type(p), "rows_sql", None)) and getattr(p, "before", False) for p in parts):
        return src   # every log it reads gives whole-row changes with before images
    if any(str(t).strip().upper().startswith(UNKEYABLE) for t in src.columns.values()):
        return src
    return ByRow(_strict(src))


def _strict(src):
    """The source with every column cast strictly, as a key is (CdcLog.cast CAST): a value TRY_CAST would make NULL
    could match another row. A misfit then fails the read instead of being recorded as drift."""
    import dataclasses

    from .moved import Moved
    if isinstance(src, Moved):
        return Moved(_strict(src.old), _strict(src.new), src.cut)
    if dataclasses.is_dataclass(src) and getattr(src, "cast", "CAST") != "CAST":
        return dataclasses.replace(src, cast="CAST")
    return src
