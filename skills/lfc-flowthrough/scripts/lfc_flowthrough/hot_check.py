"""lfc_flowthrough.hot_check: flowthrough_test's hot check, part (d) test (docs/flowthrough-parts.md): the hot tier
(lfc_flowthrough.hot) run on a zerobus_debezium.vm run's synthetic gateways, as vm's round hook (wants_vm: every round,
the run given). After round 1 it makes the hot AUTO CDC pipeline reading the gateways' staging (the snapshot, then the
change files) with no land job, and each round it waits until the hot silver equals the round's expected state
(vm's source digests, by lfc_medallion.checksum), recording how long after the round's changes were written. After the
last round, and again from the harness if the run stopped early, it stops the pipeline, checks no update is active,
deletes it, then drops its silver schema and code folder, before vm removes its own schema.

    check = HotCheck(tables=None)          # None: every table of the run
    vm.main(argv, round_hook=check)        # flowthrough_test's harness does this when the config is hot
    check.result()                         # {"pipelines", "rounds", "build", "warm", "measured", "ok"}

The hot pipeline's silver is its own schema (<run schema>_hot), apart from vm's merge silver, so both are checked
against the same expected state. Only tables the digests can render are compared (vm's: no time of day column).
"""
from __future__ import annotations

import statistics
import time

from . import hot

ACTIVE = hot.ACTIVE


class HotCheck:
    wants_vm = True   # vm.hook: every round, with the run (v=)

    def __init__(self, tables: list | None = None, keep: bool = False, wait_s: int = 900, every_s: int = 15,
                 clock=time.time, sleep=time.sleep, upload=None):
        """tables: the hot tables (None: every table of the run); keep: the pipeline only stopped (kept with its
        silver, as the run's --keep keeps its schema); wait_s: how long a round may take to show in the hot silver;
        upload(api, base): the code folder written (default: apply's code_files, uploaded)."""
        self.tables, self.keep, self.wait_s, self.every_s = tables, keep, wait_s, every_s
        self.clock, self.sleep, self.upload = clock, sleep, upload
        self.error = None
        self.d = self.n = self.api = self.wh = self.base = None
        self.rows, self.pipelines, self.torn, self.last = [], [], False, 0
        self.made = {"pipeline": None, "schema": None, "folder": None}

    # -- vm's round hook
    def __call__(self, n: int, catalog: str, schema: str, v=None) -> str:
        if v is None:
            raise ValueError("HotCheck: a vm round hook with wants_vm (vm.main(argv, round_hook=check))")
        self.last = v.s.synth_rounds
        if self.error:
            raise RuntimeError(f"hot check stopped: {self.error}")
        if self.d is None:
            try:
                self.setup(v)
            except Exception as x:   # once: a later round doesn't make a second pipeline
                self.error = f"setup: {type(x).__name__}: {str(x)[:300]}"
                self.teardown_quietly()
                raise
        row = self.wait(v, n)
        self.rows.append(row)
        if n >= self.last:
            self.teardown()
        return (f"round {n}: hot silver {'caught up' if row['caught_up'] else 'NOT caught up'} "
                f"{row['latency_s']}s after the round's changes ({row['tables']} tables)")

    def setup(self, v) -> None:
        """The deployment record for the run's synthetic gateways (no land job), the code folder, the hot silver
        schema and the hot pipeline (CAN_VIEW for users), then hot.hot_up: its table list from staging, started. [x]"""
        from zerobus_debezium import synth_source
        self.api, self.wh = v.api, v.wh
        srcs = v.synth.sources
        database = {x.split(".", 1)[0] for x in srcs}
        if len(database) != 1:
            raise ValueError(f"HotCheck: one database across the sources (got {sorted(database)})")
        gws = [{"name": g, "id": None, "root": root, "tenants": [srcs[i].split(".", 1)[1] for i in idx]}
               for g, (root, idx) in synth_source.gateways(v).items()]
        tables = [t for t in (self.tables or v.tables) if t in v.tables]
        self.n = {"catalog": v.s.catalog, "control": v.n.schema, "silver": f"{v.n.schema}_hot",
                  "log": v.log_table}
        self.base = f"/Workspace/Users/{v.me}/.flowthrough/{v.n.schema}"
        name = f"{v.n.schema}_hot"
        h = {"name": name, "id": None, "flows": tables, "tables_json": f"{self.base}/hot/{name}.json",
             "source": "staging", "gateways": [g["name"] for g in gws]}
        self.d = {"catalog": v.s.catalog, "control": v.n.schema, "database": database.pop(), "log": v.log_table,
                  "route": "gateway", "absent": [], "gateways": gws, "hot": [h]}
        self.made["folder"] = self.base
        (self.upload or _upload)(self.api, self.base)
        self.made["schema"] = f"{hot._q(self.n['catalog'])}.{hot._q(self.n['silver'])}"
        self.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {self.made['schema']}").collect()
        h["id"] = self.made["pipeline"] = hot.ensure(self.api, self.n, h, self.base, [])
        got = hot.hot_up(self.api, self.wh, self.d)
        self.pipelines = [{"name": name, "id": h["id"], "source": "staging", "gateways": h["gateways"],
                           "flows": len(tables), **got["pipelines"].get(name, {})}]
        if got["not_auto_cdc"]:
            self.pipelines[0]["not_auto_cdc"] = got["not_auto_cdc"]

    def digests(self, v, tables: list) -> tuple:
        """(expected, hot): {(table, source): (rows, digest)} of the round's expected state (vm's source side) and of
        the hot silver (each table grouped by _source). A hot table not made yet reads as missing. [x]"""
        from lfc_medallion import checksum
        from zerobus_debezium import vm as zv
        cols = {t["name"]: t["columns"] for t in zv.schema_tables(v)}
        spec = {t: zv.digest_spec(v, t, cols[t]) for t in tables}
        want = zv.sources_of(v).digests(v, spec, tables, checksum)
        got = {}
        for t in tables:
            rel = f"{self.made['schema']}.{hot._q(t)}"
            try:
                for r in v.q(checksum.query(spec[t], "databricks", rel, by="_source")):
                    got[(t, r[0])] = (int(r[1]), int(r[2] or 0))
            except (RuntimeError, OSError, ValueError):   # not made yet (its first update still running)
                continue
        return want, got

    def checkable(self, v) -> list:
        """The hot tables digests() can compare (vm's rule: a DIGEST engine, no time of day column)."""
        from zerobus_debezium import vm as zv
        times = {t["name"] for t in zv.schema_tables(v) if any(c.get("type") in zv.TIMES for c in t["columns"])}
        return [t for t in self.d["hot"][0]["flows"] if v.s.engine in zv.DIGEST and t not in times]

    def wait(self, v, n: int) -> dict:
        """Round n's row: polled until the hot silver equals the expected state, or wait_s: caught_up, latency_s
        (from the round's changes written, v.written_at[n]), wait_s (from this call), what differs at the end."""
        tables, t0 = self.checkable(v), self.clock()
        written = (getattr(v, "written_at", {}) or {}).get(n, t0)
        diff = []
        while True:
            want, got = self.digests(v, tables)
            diff = sorted(f"{t} {g}" for (t, g), x in want.items() if got.get((t, g)) != x)
            if not diff or self.clock() - t0 > self.wait_s:
                break
            self.sleep(self.every_s)
        now = self.clock()
        return {"round": n, "caught_up": not diff, "latency_s": round(now - written, 1), "wait_s": round(now - t0, 1),
                "tables": len(tables), "differs": diff[:10]}

    def teardown(self) -> list:
        """Stop the hot pipeline, check no update is active, delete it; drop the hot silver schema and the code
        folder (keep: only stopped and checked). Once (a second call does nothing). What it did, a line each. [x]"""
        if self.torn:
            return []
        self.torn, out = True, []
        from lfc_change_source import jobs, pipeline
        pid = self.made["pipeline"]
        if pid:
            pipeline.stop(self.api, pid)
            self.api.poll_until(lambda: pipeline.get(self.api, pid),
                                lambda p: p.get("state") in ("IDLE", "FAILED"), every=10, timeout=900)
            u = pipeline.newest_update(self.api, pid)
            st = pipeline.get_update(self.api, pid, u).get("state") if u else ""
            if st in ACTIVE:
                raise RuntimeError(f"hot pipeline {pid}: update {u} still {st} after stop; not deleted")
            if self.keep:
                return [f"stopped hot pipeline {pid}; kept with {self.made['schema']} and {self.made['folder']}"]
            pipeline.delete(self.api, pid)
            out.append(f"stopped and deleted hot pipeline {pid}")
        if self.made["schema"]:
            self.wh.sql(f"DROP SCHEMA IF EXISTS {self.made['schema']} CASCADE").collect()
            out.append(f"dropped {self.made['schema']}")
        if self.made["folder"]:
            jobs.delete_folder(self.api, self.made["folder"])
            out.append(f"removed {self.made['folder']}")
        return out

    def teardown_quietly(self) -> list:
        """teardown, its failure a line too (the harness's cleanup goes on)."""
        try:
            return self.teardown()
        except Exception as x:  # noqa: BLE001 -- said; the run's own cleanup still runs
            return [f"teardown failed: {type(x).__name__}: {str(x)[:300]}"]

    def result(self) -> dict:
        """The check for a results line: the pipelines, every round's row, round 1 apart (build: the snapshot and its
        first changes), round 2 the warm round, the steady rounds' median latency, ok (every round caught up)."""
        by = {r["round"]: r for r in self.rows}
        steady = [r["latency_s"] for k, r in by.items() if k >= 3 and r["caught_up"]]
        return {"pipelines": self.pipelines, "rounds": self.rows, "build": by.get(1), "warm": by.get(2),
                "measured": {"latency_s": round(statistics.median(steady), 1) if steady else None,
                             "steady_rounds": len(steady)},
                "ok": not self.error and bool(self.rows) and all(r["caught_up"] for r in self.rows),
                **({"error": self.error} if self.error else {})}


def _upload(api, base: str) -> None:
    from . import apply
    apply.upload(api, base, apply.code_files())
