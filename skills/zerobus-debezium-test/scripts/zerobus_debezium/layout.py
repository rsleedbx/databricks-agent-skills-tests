"""layout: which producer and which silver schema take each table when a run splits them, by the shell's one rule,
crc32(name) % K (canonical_sql.shard_of, which fanout.py's Spark crc32 and placement.py agree with).

  DBZ_SHARDS=K       K Debezium Servers a source, server k the tables of shard k, each its own changefeed from T
                     (one CockroachDB connector with 1000 tables doesn't start within the engine's 40 s)
  PLACEMENT=<yaml>   a composite placement (placement.py): each group's servers, bronze (own: cdc_log_<table>) and
                     silver (pipeline: AUTO CDC, merge: MERGE), one numbering of servers over the groups
  PIPES=K, SPLIT=1   silver over K schemas a source (<silver schema>_s<k>), each shard its own FlowThrough step, the
                     K at once (Unity Catalog holds 10,000 tables a schema, and each source table makes 2 in silver)

A shard no table falls in is left out: an empty include list would capture every table, and a schema of no tables
has nothing to keep.

    layout.split(["customers", "orders", "visits"], 2)   # {0: [...], 1: [...]}
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))   # canonical_sql.py, this skill's
from canonical_sql import shard_of  # noqa: E402


def split(tables, k: int) -> dict[int, list]:
    """{shard: its tables, in their order} for k shards (k 1: every table in shard 0), each shard with a table."""
    out: dict[int, list] = {}
    for t in tables:
        out.setdefault(shard_of(t, k) if k > 1 else 0, []).append(t)
    return dict(sorted(out.items()))


def placed(path: str, tables) -> dict:
    """PLACEMENT (composite): {table: {group, bronze (own | shared), silver (pipeline | merge), server}} from the
    placement file (placement.py's rule: each group's servers in one numbering)."""
    import yaml
    from placement import place
    with open(path) as f:
        rows, _ = place(yaml.safe_load(f)["groups"], list(tables))
    return {r[0]: {"group": r[1], "bronze": r[2], "silver": r[3], "server": int(r[4])} for r in rows}


def servers(s, tables) -> dict[int, list]:
    """{server: its tables} for a source's producers: a placement's servers, else DBZ_SHARDS' shards."""
    if s.placement:
        out: dict[int, list] = {}
        for t, r in placed(s.placement, tables).items():
            out.setdefault(r["server"], []).append(t)
        return dict(sorted(out.items()))
    return split(tables, s.dbz_shards)


def silver_shards(s) -> int:
    """How many silver schemas a source has: PIPES with SPLIT=1, else 1."""
    return s.pipes if s.split else 1
