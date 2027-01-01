"""harness_run: the helpers vm and vm_app share on a run (its Stop, the rows each source holds, the silver schema a source writes to, the tables whose history silver keeps)."""
from __future__ import annotations

from zerobus_debezium import destination, layout


# how a table's name is quoted in the source's SQL (Informix: "x" is a string without DELIMIDENT; Oracle:
# ddl.py's names unquoted, kept in upper case)
QUOTE = {"informix": "", "mysql": "`", "oracle": "", "db2": ""}


class Stop(Exception):
    """The run's end before its last step: exit rc (2: a prerequisite or a setup step; 1: a claim that ends it)."""

    def __init__(self, msg: str, rc: int = 2):
        super().__init__(msg)
        self.rc = rc


def counts(v, db=None) -> list[tuple[str, int]]:
    """Each model table's rows on source db (the current one when not given)."""
    qt, named = QUOTE.get(v.s.engine, '"'), {x.upper(): x for x in v.tables}   # as the source names it
    sql = "".join(f"SELECT '{named.get(t['name'].upper(), t['name'])}' AS tbl, COUNT(*) AS n FROM {qt}{t['name']}{qt};\n"
                  for t in v.model_tables)
    out = []
    for x in v.src_on(db or v.db, sql, srcq=True).splitlines():
        p = x.split("\t")
        if len(p) == 2 and p[1].isdigit() and p[0] != "tbl":
            out.append((p[0], int(p[1])))
    return out


def hist_tables(v) -> set:
    """The tables whose history silver keeps: every keyed one, or those the plan gives scd2 (vm_app.use_plan)."""
    h = getattr(v, "hist", None)
    return v.keyed if h is None else h


def silver_of(v, i: int, t: str | None = None) -> str:
    """Source i's silver schema, quoted; with PIPES=K and SPLIT=1, table t's shard's (layout); SILVER_BY=group: the
    run's own schema, every source's (a table group's one silver table)."""
    if v.s.silver_by == "group":
        return destination.q(v.s.catalog, v.n.schema)   # both quoted, as silver splits it (v.T quotes the catalog)
    k = layout.silver_shards(v.s)
    return destination.q(v.s.catalog, v.n.silver_schema(i, None if k == 1 else layout.shard_of(t, k)))
