"""run_sources: a run's steps on its sources: the VM's (vm_run) or the synthetic sources' (synth_run), and the
sources classes each one (VmSources, SynthSources) that sources_of picks by the run's settings."""

from __future__ import annotations

import contextlib
import time

from zerobus_debezium import (
    change_sources,
    harness_run,
    modes,
    outputs,
    producers,
    round_steps,
    run_claims,
    schema_document,
    silver_build,
    snapshot_export,
    snapshot_tables,
    source_changes,
    synth_source,
    vm_app,
)

def run(v: harness_run.Vm) -> None:
    """The run's parts its settings take (modes.steps: --rounds 0, --phase 1 and 2 leave some out)."""
    return harness_run.sources_of(v).run(v, modes.steps(v.s))


def vm_run(v: harness_run.Vm, do: dict) -> None:
    """run on the VM's sources: the source, its export and producers, round 1, the snapshot, silver's rounds and
    the parts after them."""
    with round_steps.round_trace(v, "setup"):
        v.go(f"{v.P} info >/dev/null 2>&1 || command -v podman >/dev/null")
        producers.free_port(v)
        source_changes.make_source(v)
        if do["source_only"]:   # --phase 0: the master built or found; the run's containers go with its cleanup
            return
        change_sources.detect_fk_mode(v)
        if do["snapshot"]:
            snapshot_export.export_snapshot(v)
        client = producers.make_destination(v)
        producers.start_producers(v, client)
        outputs.diagram(v)   # what the run made: the source, its capture, the producer, Zerobus and bronze
        if do["snapshot"] and harness_run.exports_later(v):
            snapshot_export.export_csv(v)
        if do["round1"]:
            round_steps.round1(v)
        if do["snapshot"]:
            snapshot_export.snapshot_phase(v)
            v.extra = {db.i: snapshot_tables.snapshots(v, db.i) for db in v.dbs}
            vm_app.make_plan(v)   # --plan: what each table gets in silver
            if do["gold"]:
                silver_build.prepare_gold(v)
            schema_document.trace(v, "1-at-T")
    if do["rounds"]:
        round_steps.silver_rounds(v)
    if do["app"]:
        with round_steps.round_trace(v, "app"):
            vm_app.rounds(v, silver_build.run_silver, round_steps.hook)
    if do["scale"]:
        with round_steps.round_trace(v, "scale"):
            modes.scale(v, silver_build.run_silver, harness_run.schema_tables(v))
    if do["producers"]:
        with round_steps.round_trace(v, "producers"):
            if not do["scale"]:
                time.sleep(60)   # --rounds 0 --phase 1: the producers only, a minute after they start
            modes.producers(v)


def synth_run(v: harness_run.Vm, do: dict) -> None:
    """--synth: run()'s steps with synthetic sources: their files, schema and change log (synth_source.setup) in
    place of the source, its producers and export; then round 1, the snapshot contract and silver's rounds as run()
    has them."""
    with round_steps.round_trace(v, "setup"):
        synth_source.setup(v)
        v.write("schema.tsv", harness_run.tsv_of(v.file("schema.yaml")))
        v.keyed = {x.split("\t")[0] for x in v.read("schema.tsv").splitlines() if x.split("\t")[4] == "1"}
        if do["round1"]:
            round_steps.round1(v)
        if do["snapshot"]:
            snapshot_tables.contract(v, False)
            v.extra = {db.i: snapshot_tables.snapshots(v, db.i) for db in v.dbs}
            schema_document.trace(v, "1-at-T")
    if do["rounds"]:
        round_steps.silver_rounds(v)


class VmSources:
    """A run's sources on the VM: its databases, their capture and producers. Each method calls a sibling module's function by that module's name when it runs (a test's patch of that module takes)."""
    on_vm = True   # containers, a run folder and producers on the VM (cleanup, leftovers, --keep's park)

    def run(self, v: harness_run.Vm, do: dict) -> None:
        return vm_run(v, do)

    def round_(self, v: harness_run.Vm, n: int, part: str) -> None:
        return source_changes.vm_round(v, n, part)

    def schema(self, v: harness_run.Vm) -> None:
        return schema_document.vm_schema(v)

    def digests(self, v: harness_run.Vm, spec: dict, tables: list, checksum) -> dict:
        return run_claims.vm_digests(v, spec, tables, checksum)

    def later_rounds(self, v: harness_run.Vm) -> list:
        return []

    @contextlib.contextmanager
    def reading(self, v: harness_run.Vm, db):
        """Source db's database the one v.src reads while in it (then the first again)."""
        v.use(db.i)
        try:
            yield
        finally:
            v.use(1)

    def diff_side(self, v: harness_run.Vm, db, t: str) -> tuple:
        """offending's source side of table t: (engine, relation, where, run) for checksum.diff, read in the VM."""
        qt = ("[", "]") if v.s.engine == "sqlserver" else (harness_run.QUOTE.get(v.s.engine, '"'),) * 2

        def src(q: str) -> list:
            return [x.split("\t") for x in v.src(q + ";\n", srcq=True).splitlines()[1:] if x.strip()]
        return run_claims.DIGEST[v.s.engine], f"{qt[0]}{t}{qt[1]}", "", src

    def gateway_entry(self, v: harness_run.Vm, i: int, table: str) -> dict | None:
        return None


def synth_upto(v: harness_run.Vm):
    """--synth: what a reader up to the complete position holds: the events every producer has landed (a slow one
    --synth-lag-rounds behind, a round's --synth-head share), as a predicate on the events (Landing.complete_sql);
    a gateway's: the last round written."""
    n = getattr(v, "synth_round", 0)
    return n if synth_source.gateway(v) else synth_source.landing(v).complete_sql(n, f"{v.T}.{synth_source.EVENTS}")


class SynthSources:
    """--synth: synthetic sources (synth_source), nothing on the VM: every method VmSources has, its own (not
    inherited, so a step added there can't run the VM's here)."""
    on_vm = False

    def run(self, v: harness_run.Vm, do: dict) -> None:
        return synth_run(v, do)

    def round_(self, v: harness_run.Vm, n: int, part: str) -> None:
        return source_changes.synth_round_(v, n, part)

    def schema(self, v: harness_run.Vm) -> None:
        return schema_document.synth_schema(v)

    def digests(self, v: harness_run.Vm, spec: dict, tables: list, checksum) -> dict:
        """The expected state after the last round written."""
        return synth_source.digests(v, spec, tables, synth_upto(v), checksum)

    @contextlib.contextmanager
    def reading(self, v: harness_run.Vm, db):
        """Nothing to switch: every source's expected state is one query on the warehouse."""
        yield

    def diff_side(self, v: harness_run.Vm, db, t: str) -> tuple:
        """offending's source side of table t: source db's rows of the expected state after the last round written
        (digests' upto), a query on the warehouse."""
        return "databricks", f"({synth_source.expected_sql(v, t, synth_upto(v))}) e", \
            f"_source = '{v.destp[db.i]}'", v.q

    def later_rounds(self, v: harness_run.Vm) -> list:
        """--synth-rounds: rounds 3.. as round 2."""
        return [(f"round-{k}", lambda v, k=k: round_steps.synth_round(v, k)) for k in range(3, v.s.synth_rounds + 1)]

    def gateway_entry(self, v: harness_run.Vm, i: int, table: str) -> dict | None:
        """--synth-producer gateway: source i's table as its gateway's schema file gives it, else None."""
        return synth_source.gateway_entry(v, i, table)


VM_SOURCES, SYNTH_SOURCES = VmSources(), SynthSources()

VM_SOURCES, SYNTH_SOURCES = VmSources(), SynthSources()
