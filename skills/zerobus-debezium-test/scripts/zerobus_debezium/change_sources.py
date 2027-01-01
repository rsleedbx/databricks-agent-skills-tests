"""change_sources: each source table's change source over the run's change log (its own log after a move),
the foreign key actions MySQL needs, and the table groups' change sources (SILVER_BY=group)."""

from __future__ import annotations

import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-change-source", "lfc-log-silver"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import debezium, gateway_log  # noqa: E402
from lfc_change_source.cdc_log import CdcLog, complete_sql  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.group_log import GroupLog  # noqa: E402
from lfc_log_silver import fk, flowthrough  # noqa: E402
from zerobus_debezium import harness_run, settings, snapshot_tables, synth_source  # noqa: E402

def sources(v: harness_run.Vm, i: int) -> dict:
    """{table: its change source} for source i: a CdcLog over the shared log (or the table's own after a move), typed
    by the union schema (a column source i lacks gets its default), drift recorded (TRY_CAST) unless ON_DRIFT=fail,
    and CockroachDB's replays (ts_ns is when Debezium sent the event) left out of the history (PostgreSQL's: a
    replay has its event's LSN)."""
    out = {}
    for t in harness_run.schema_tables(v):
        entry = harness_run.sources_of(v).gateway_entry(v, i, t["name"])
        if entry:   # a gateway's events: its columns by id, its cursor
            out[t["name"]] = gateway_log.from_gateway(v.destp[i], v.moved.get(t["name"], v.log_table), entry,
                                                      f"{v.destp[i]}.{t['name']}")
            continue
        cols = {c["name"]: harness_run.db_type(c) for c in t["columns"]}
        ins = t["name"] in getattr(v, "appended", ())   # --plan's append: its inserts kept (no key, no before images: appended)
        out[t["name"]] = CdcLog(
            v.destp[i], v.moved.get(t["name"], v.log_table), t["name"], f"{v.destp[i]}.{t['name']}",
            keys=[] if ins else [c["name"] for c in t["columns"] if c.get("primary_key")], columns=cols, seq=v.e.seq,
            kinds={c["name"]: k for c in t["columns"] if (k := debezium.kind_of(cols[c["name"]]) or
                   (c.get("type") if c.get("type") in harness_run.TIMES else None))},
            precision={c: p for (tb, c), p in getattr(v, "precision", {}).get(i, {}).items() if tb == t["name"]},
            cast="TRY_CAST" if v.s.on_drift == "record" else "CAST",
            defaults={c["name"]: str(c["default"]) for c in t["columns"] if c.get("default") not in (None, "")},
            replays_ns=v.replay, binhex=v.s.engine == "mysql",
            before=(v.s.before or (synth_source.keyless_before(v) and not any(c.get("primary_key") for c in t["columns"])))
            and not ins,
            producer=harness_run.log_producer(v), late=synth_source.lookback(v))
    return out


def fk_mode(version: str, native=None, given: str | None = None) -> str:
    """MySQL's foreign key actions: "apply" (silver derives them: InnoDB applies ON DELETE CASCADE / SET NULL below the
    binlog, MariaDB's and MySQL's through 9.5) or "logged" (9.6 on handles them in the server, which logs them, unless
    innodb_native_foreign_keys=ON). given (--fk-actions) wins; native() reads innodb_native_foreign_keys ("1" on)."""
    if given:
        return given
    m = re.match(r"(\d+)\.(\d+)", version or "")
    if "mariadb" in (version or "").lower() or not m or int(m[1]) * 100 + int(m[2]) < 906:
        return "apply"
    return "apply" if native is not None and str(native()).strip() == "1" else "logged"


def detect_fk_mode(v: harness_run.Vm) -> None:
    """v.fk_mode for MySQL (fk_mode on the source's version), else None: the other engines log their actions."""
    v.fk_mode = None
    if v.s.engine != "mysql":
        return
    v.use(1)
    v.fk_mode = fk_mode(v.version, lambda: (v.src("SELECT @@innodb_native_foreign_keys;").splitlines() or [""])[-1],
                        v.s.fk_actions)
    v.observe("fk-actions", f"MySQL {v.version}: foreign key actions "
              + ("applied to silver (the binlog lacks them)" if v.fk_mode == "apply" else "in the binlog")
              + (" (--fk-actions)" if v.s.fk_actions else ""))


def with_fk_actions(v: harness_run.Vm, i: int, srcs: dict) -> dict:
    """MySQL: what a parent's delete does through its foreign keys (ON DELETE CASCADE, SET NULL) isn't in the binlog
    (InnoDB applies it below it, through 9.5), so silver derives it (lfc_log_silver fk): each child's source wrapped,
    its state before its changes its snapshot. The model's keys (an app's: collected); an appended child keeps its
    inserts; its state before its changes is the snapshot silver reads (a checkpoint once there is one). Only when
    v.fk_mode is "apply" (detect_fk_mode); other engines log them."""
    if getattr(v, "fk_mode", None) != "apply":   # logged, or not MySQL
        return srcs
    app = getattr(v, "appended", set())
    es = {c: e for c, e in fk.edges(v.model_tables, [t for t in srcs if t not in app]).items()}
    if not es:
        return srcs
    prev = {}   # after the first round: each child's state, so a checkpoint is its start as it is silver's
    if i in getattr(v, "last_to", {}):
        for sch in {harness_run.silver_of(v, i, t) for t in es}:
            prev.update(flowthrough.load(v.wh, sch))
    snaps = {}
    for t in es:   # its snapshot as silver reads it (flowthrough.snapshot_of: a checkpoint's, else T's)
        x = flowthrough.snapshot_of(prev, t, v.extra.get(i, {}))
        if x.get("snapshot_table") and x.get("position") is not None:
            snaps[t] = (f"SELECT * FROM {x['snapshot_table']}", x["position"])
    return fk.with_actions(srcs, es, snaps)


def uptos(v: harness_run.Vm) -> dict:
    """{source: the round's position}: each source's newest event (Debezium sends each key's changes in order), or T
    before any; one statement for every source (the log grouped by its destination's prefix, <prefix>.<table>). With
    --dbz-shards a source has K producers, each its own order; a round runs silver only once every source's expected
    changes are in the log (changes_claim, probes), so no shard still has one of them to send."""
    k = v.destp[v.dbs[0].i].count(".") + 1   # every source's prefix has as many parts
    got = {r[0]: r[1] for r in v.q(complete_sql(v.log_table, v.seqx, f"substring_index(destination, '.', {k})",
                                                harness_run.log_producer(v)))
           } if v.dbs else {}
    return {db.i: Position(v.e.seq, str(got[v.destp[db.i]]) if got.get(v.destp[db.i]) is not None
                           else snapshot_tables.t_position(v, db.i)) for db in v.dbs}


def group_sources(v: harness_run.Vm) -> dict:
    """{table: its table group's change source} (SILVER_BY=group): every source's CdcLog of it (sources()), a member
    each under its destination prefix (_source). MySQL's derived foreign key actions are refused: a group's changes
    are the log's own."""
    if getattr(v, "fk_mode", None) == "apply":
        raise ValueError("SILVER_BY=group: MySQL's derived foreign key actions (fk_mode apply) need silver by source")
    per = {db.i: sources(v, db.i) for db in v.dbs}
    return {t: GroupLog.of({v.destp[db.i]: per[db.i][t] for db in v.dbs if t in per[db.i]}) for t in per[v.dbs[0].i]}


def settle_silver_by(v: harness_run.Vm) -> None:
    """--silver-by not given: group where settings.by_group holds and every table makes a group (group_sources: a
    keyless table, members unalike or MySQL's derived foreign key actions don't), else source; said once."""
    if v.s.silver_by:
        return
    why = "" if settings.by_group(v.s) else "the run's settings (settings.by_group)"
    if not why:
        try:
            group_sources(v)
        except ValueError as x:
            why = str(x)[:200]
    import dataclasses
    if why and v.s.shared_snapshot:   # a source's own silver would read every source's rows
        v.claim("silver-by", False, f"--shared-snapshot needs silver a group, and it can't be: {why}")
        raise harness_run.Stop("silver-by", 1)
    v.s = dataclasses.replace(v.s, silver_by="source" if why else "group")
    v.r.s = v.s
    v.observe("silver-by", f"{v.s.silver_by}" + (f": by source for {why}" if why else ": every table a table group"))
