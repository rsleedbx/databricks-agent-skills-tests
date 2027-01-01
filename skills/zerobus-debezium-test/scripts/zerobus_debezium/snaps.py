"""snaps: --snap's rules for every entry point, from the snapshot registry (lfc_change_source.snapshot, which says the
engines each method can take): what each entry point wired, why one refuses a method for an engine, its default, and
the run's routing Policy (one builder for vm, run and stream).

    from zerobus_debezium import snaps
    snaps.refused("vm", "qbc", "mysql")        # "SNAP=qbc: postgres only in vm so far; ..." ('' when it takes it)
    snaps.default_snap("workspace", "db2")     # "jdbc"
    snaps.policy("cockroachdb", "files", "`c`.`s`.`cdc_log`", history="all")   # its snapshot_method: volume

It imports only packages the workspace rounds load too (no lfc_vm), so run and stream use it.
"""
from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
for dep in ("lfc-change-source", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import snapshot as registry  # noqa: E402
from lfc_routing.routing import Policy  # noqa: E402

# --snap's names for the snapshot registry's methods (lfc_change_source.snapshot, which says the engines each can take):
# files: the source's export uploaded to the run's Volume (the registry's volume); object_store: written by the source
# to cloud storage, read through an external volume; remote_query: each table read once through the run's UC connection
# on the warehouse, after the change capture starts (replay); qbc: a query-based pipeline; jdbc: Spark's jdbc read
SNAP_METHOD = {"files": "volume", "object_store": "object_store", "remote_query": "remote_query", "qbc": "qbc",
               "jdbc": "jdbc"}
# what each entry point has wired, by --snap name: the engines it takes it for (every engine the registry allows, else
# these). vm: python -m zerobus_debezium.vm (and run_all, scale_grid, fan-in through it); workspace: zerobus_debezium.bronze_rounds
# and stream, Debezium Server in a notebook
ALL = registry.ENGINES
WIRED = {"vm": {"files": ALL, "remote_query": ALL, "object_store": ("cockroachdb",), "qbc": ALL,
                "jdbc": tuple(e for e in ALL if e != "informix")},   # vm's jdbc: one job a source, after round 1
         # jdbc: qbc's positions (run: none, the snapshot read after the capture landed a change; stream: the log's
         # newest event, read just before it), not the source's (intake.POSITION_NOW). Not Informix: jdbc.url has no
         # form for it, and its rounds run through stream on existing tables, not tried with jdbc
         "workspace": {"qbc": ALL, "jdbc": tuple(e for e in ALL if e != "informix"),
                       # remote_query: on the warehouse through the route's UC connection (workspace.snapshot)
                       "remote_query": tuple(e for e in ALL if e not in ("informix", "db2"))}}


def refused(entry: str, snap: str, engine: str) -> str:
    """Why entry point `entry` (WIRED) can't take --snap `snap` for `engine`, or '': the registry's reason when the
    engine can't take the method at all, else not wired there yet."""
    wired = WIRED[entry]
    if snap not in wired:
        known = f" (the registry's {SNAP_METHOD[snap]})" if SNAP_METHOD.get(snap, snap) != snap else ""
        return f"SNAP={snap}{known}: {entry} takes {', '.join(wired)} so far; the rest is not supported yet"
    why = registry.check(SNAP_METHOD[snap], engine)   # "<method>: <engine>: <reason>"
    if why:
        return f"SNAP={why}" if SNAP_METHOD[snap] == snap else f"SNAP={snap}, the registry's {why}"
    if engine not in wired[snap]:
        return f"SNAP={snap}: {', '.join(e for e in wired[snap] if not registry.check(SNAP_METHOD[snap], e))} only " \
               f"in {entry} so far; the others are not supported yet"
    return ""


def default_snap(entry: str, engine: str) -> str:
    """The --snap an entry point takes for `engine` when none is given. vm: remote_query where it's wired (no file
    leaves the source; before images give history its version at T), else files (CockroachDB's EXPORT as of T, the
    export of an engine no UC connection reads); workspace: the registry's default (qbc, else jdbc), else
    remote_query where the default isn't one the workspace takes (CockroachDB's files)."""
    if entry == "workspace":
        d = {m: n for n, m in SNAP_METHOD.items()}[registry.default(engine)]
        return "remote_query" if refused(entry, d, engine) and not refused(entry, "remote_query", engine) else d
    return "remote_query" if engine != "cockroachdb" and not refused("vm", "remote_query", engine) else "files"


def apart(name: str, snap: str, sep: str = "_") -> str:
    """A name a snapshot method keeps to itself: jdbc's, beside qbc's. A UC connection's type is fixed when it is made,
    and qbc's pipeline makes streaming tables a jdbc write can't replace, so jdbc's connection and snapshot schema get
    `<sep>jdbc` after the name; the other methods keep it."""
    return f"{name}{sep}jdbc" if snap == "jdbc" else name


# --observe's help in run and stream (vm: settings.observe), passed to flowthrough.step as observe_rounds
OBSERVE = ("the first silver rounds (that many) by flowthrough.observe: each keyed table a view over its snapshot and "
           "the log, its proposed route recorded, a keyless one left out; the round after pins the plan")


def observe_refused(observe: int, rounds: int) -> str:
    """Why --observe can't take `observe` in a run of `rounds` silver rounds ('' when it can): a later round has to
    pin the plan, or the run never checks it."""
    if observe == 0 or 0 < observe < rounds:   # none observed: any run, --rounds 0 too
        return ""
    return f"--observe {observe}: 0 to {rounds - 1}, so a later one of the run's {rounds} silver rounds pins the plan"


def policy(engine: str, snap: str, shared_log: str, **choices) -> Policy:
    """The run's routing.Policy, whatever its entry point: its engine, its snapshot method (--snap, in the registry's
    name) and the caller's choices (history, silver_chosen, own_table, ...)."""
    # the run's method for every table (snapshot_small off): the entry point takes one snapshot method a run
    return Policy(shared_log=shared_log, engine=engine, snapshot_method=SNAP_METHOD.get(snap, snap),
                  **{"snapshot_small": "", **choices})
