"""lfc_flowthrough.hot_check: flowthrough_test's hot check, part (d) test (docs/flowthrough-parts.md): the hot tier
(lfc_flowthrough.hot) run on a zerobus_debezium.vm run's synthetic gateways, as vm's round hook (wants_vm: every round,
the run given). After round 1 it makes the hot AUTO CDC pipeline reading the gateways' staging (the snapshot, then the
change files) with no land job, and each round it waits until the hot silver equals the round's expected state
(vm's source digests, by lfc_medallion.checksum), recording how long after the round's changes were written. vm calls
its close() before vm's own cleanup (the harness calls it again if that failed): the pipeline stopped, no update
active, deleted, then its silver schema and code folder dropped.

    check = HotCheck(tables=None)          # None: every table of the run
    vm.main(argv, round_hook=check)        # flowthrough_test's harness does this when the config is hot
    check.result()                         # {"pipelines", "rounds", "build", "warm", "measured", "ok", "teardown"}

The hot pipeline's silver is its own schema (<run schema>_hot), apart from vm's merge silver, so both are checked
against the same expected state. Only tables the digests can render are compared (vm's: no time of day column), and
not those hot_up left out (not an AUTO CDC flow). The first poll comes after vm's own round step (its merge silver and
checks): a round caught up at its first poll has latency_s as an upper bound (row "bound": "upper").
"""
from __future__ import annotations

import statistics
import time

from . import hot

ACTIVE = hot.ACTIVE
NOT_MADE = ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND")   # a hot table its pipeline hasn't made yet


class HotCheck:
    wants_vm = True   # vm.hook: every round, with the run (v=); vm.main calls close(v) before its cleanup

    def __init__(self, tables: list | None = None, keep: bool = False, wait_s: int = 900, every_s: int = 15,
                 clock=time.time, sleep=time.sleep, upload=None):
        """tables: the hot tables (None: every table of the run); keep: the pipeline only stopped (kept with its
        silver, as the run's --keep keeps its schema); wait_s: how long a round may take to show in the hot silver;
        upload(api, base): the code folder written (default: apply's code_files, uploaded)."""
        self.tables, self.keep, self.wait_s, self.every_s = tables, keep, wait_s, every_s
        self.clock, self.sleep, self.upload = clock, sleep, upload
        self.error = None
        self.d = self.n = self.api = self.wh = self.base = None
        self.rows, self.pipelines, self.torn, self.last, self.lines = [], [], False, 0, []
        self.skipped, self.started, self.synced, self.exists, self.round = [], False, set(), set(), 0
        self.absent = []
        self.made = {"pipeline": None, "schema": None, "folder": None}

    # -- vm's round hook
    def __call__(self, n: int, catalog: str, schema: str, v=None) -> str:
        if v is None:
            raise ValueError("HotCheck: a vm round hook with wants_vm (vm.main(argv, round_hook=check))")
        self.last, self.round = v.s.synth_rounds, n
        if self.error:
            raise RuntimeError(f"hot check stopped: {self.error}")
        if self.d is None:
            try:
                self.setup(v)
            except Exception as x:   # once: a later round doesn't make a second pipeline
                self.error = f"setup: {type(x).__name__}: {str(x)[:300]}"
                self.teardown_quietly()
                raise
        try:
            if n not in self.synced:   # the list again: a member staged since (hot_sync restarts only on a change)
                self.sync()
            row = self.wait(v, n)
        except Exception as x:   # a round not checked is a round not caught up
            self.rows.append({"round": n, "caught_up": False, "error": f"{type(x).__name__}: {str(x)[:300]}"})
            raise
        self.rows.append(row)
        return (f"round {n}: hot silver {'caught up' if row['caught_up'] else 'NOT caught up'} "
                f"{row['latency_s']}s after the round's changes ({row['tables']} tables)")

    def close(self, v=None) -> list:
        """vm.main's call before its cleanup (the run's schema, the staging volumes): teardown_quietly."""
        return self.teardown_quietly()

    def setup(self, v) -> None:
        """The deployment record for the run's synthetic gateways (no land job), the code folder, the hot silver
        schema and the hot pipeline (CAN_VIEW for users), then sync. [x]"""
        from zerobus_debezium import synth_source
        if not getattr(v.s, "synth", False) or getattr(v.s, "synth_producer", "gateway") != "gateway":
            raise ValueError("HotCheck: a --synth --synth-producer gateway run (its gateways' staging is what it reads)")
        self.api, self.wh = v.api, v.wh
        srcs = v.synth.sources
        database = {x.split(".", 1)[0] for x in srcs}
        if len(database) != 1:
            raise ValueError(f"HotCheck: one database across the sources (got {sorted(database)})")
        gws = [{"name": g, "id": None, "root": root, "tenants": [srcs[i].split(".", 1)[1] for i in idx]}
               for g, (root, idx) in synth_source.gateways(v).items()]
        tables = [t for t in (v.tables if self.tables is None else self.tables) if t in v.tables]
        self.absent = [t for t in (self.tables or []) if t not in v.tables]   # named, not a table of the run
        if not tables:
            raise ValueError(f"HotCheck: none of the hot tables {self.tables} is a table of the run")
        hs = f"{v.n.schema}_hot"   # its silver and its state (_hot) both, apart from vm's run schema
        self.n = {"catalog": v.s.catalog, "control": hs, "silver": hs, "log": v.log_table}
        self.base = f"/Workspace/Users/{v.me}/.flowthrough/{v.n.schema}"
        name = f"{v.n.schema}_hot"
        h = {"name": name, "id": None, "flows": tables, "tables_json": f"{self.base}/hot/{name}.json",
             "source": "staging", "gateways": [g["name"] for g in gws]}
        self.d = {"catalog": v.s.catalog, "control": hs, "database": database.pop(), "log": v.log_table,
                  "route": "gateway", "absent": [], "gateways": gws, "hot": [h]}
        self.made["folder"] = self.base
        (self.upload or _upload)(self.api, self.base)
        self.made["schema"] = f"{hot._q(self.n['catalog'])}.{hot._q(self.n['silver'])}"
        self.wh.sql(f"CREATE SCHEMA IF NOT EXISTS {self.made['schema']}").collect()
        h["id"] = self.made["pipeline"] = hot.ensure(self.api, self.n, h, self.base, [])
        self.sync()
        if not self.checkable(v):
            raise ValueError(f"HotCheck: no hot table to compare (a time of day column, or not AUTO CDC: "
                             f"{self.skipped or tables})")

    def sync(self) -> None:
        """hot.hot_up: the pipeline's list from staging, started; the tables it left out kept (not compared), and
        whether it started (not while staging isn't readable: tried again next round). [x]"""
        got = hot.hot_up(self.api, self.wh, self.d)
        self.synced.add(self.round)
        h = self.d["hot"][0]
        p = got["pipelines"].get(h["name"], {})
        self.skipped = [x["table"] for x in got["not_auto_cdc"]]
        self.started = self.started or bool(p.get("started"))
        self.pipelines = [{"name": h["name"], "id": h["id"], "source": "staging", "gateways": h["gateways"],
                           "flows": len(h["flows"]), **p,
                           **({"not_auto_cdc": got["not_auto_cdc"]} if got["not_auto_cdc"] else {}),
                           **({"not_in_run": self.absent} if self.absent else {})}]

    def digests(self, v, tables: list) -> tuple:
        """(spec, expected): each table's digest spec and the round's expected state {(table, source): (rows,
        digest)} (vm's source side, read once a round). [x]"""
        from lfc_medallion import checksum
        from zerobus_debezium import vm as zv
        cols = {t["name"]: t["columns"] for t in zv.schema_tables(v)}
        spec = {t: zv.digest_spec(v, t, cols[t]) for t in tables}
        return spec, zv.sources_of(v).digests(v, spec, tables, checksum)

    def hot_digests(self, v, spec: dict) -> tuple:
        """(got, missing): the hot silver's {(table, source): (rows, digest)}, each table grouped by _source (the
        tables seen made in one UNION ALL, the others one at a time until they are), and the tables not made yet
        (their first update still running); any other query error raises. [x]"""
        from lfc_medallion import checksum

        schema = self.made["schema"]

        def q(t):
            rel = f"{schema}.{hot._q(t)}"
            return f"SELECT '{t}' AS tbl, g, n_rows, digest FROM ({checksum.query(spec[t], 'databricks', rel, by='_source')})"
        from zerobus_debezium import vm as zv
        got, missing, rows = {}, [], []
        made = [t for t in spec if t in self.exists]
        for k in range(0, len(made), zv.DIGEST_CHUNK):   # vm's chunk: a statement's size stays bounded
            part = made[k:k + zv.DIGEST_CHUNK]
            try:
                rows += list(v.q(" UNION ALL ".join(q(t) for t in part)))
            except (RuntimeError, OSError, ValueError) as x:   # one gone for a moment: each read on its own below
                if not any(w in str(x) for w in NOT_MADE):
                    raise
                self.exists -= set(part)
        for t in spec:
            if t in self.exists:
                continue
            try:
                rows += list(v.q(q(t)))
                self.exists.add(t)
            except (RuntimeError, OSError, ValueError) as x:
                if not any(w in str(x) for w in NOT_MADE):
                    raise
                missing.append(t)
        for r in rows:
            got[(r[0], r[1])] = (int(r[2]), int(r[3] or 0))
        return got, missing

    def checkable(self, v) -> list:
        """The hot tables compared: a DIGEST engine, no time of day column (vm's rule), not left out by hot_up."""
        from zerobus_debezium import vm as zv
        st = zv.schema_tables(v)
        known = {t["name"] for t in st}
        times = {t["name"] for t in st if any(c.get("type") in zv.TIMES for c in t["columns"])}
        return [t for t in self.d["hot"][0]["flows"]
                if v.s.engine in zv.DIGEST and t in known and t not in times and t not in self.skipped]

    def wait(self, v, n: int) -> dict:
        """Round n's row: polled until the hot silver equals the expected state (no group missing, differing or
        extra), or wait_s: caught_up, latency_s (from the round's changes written, v.written_at[n]), first_poll_s
        (when the first poll came, the same clock), wait_s (from this call), what differs at the end, latency_from
        (written, or the first poll when the round has no stamp), poll_s (the last poll's read: latency_s is up to
        every_s + poll_s late)."""
        tables = self.checkable(v)
        if not tables:
            raise ValueError(f"HotCheck: no hot table to compare in round {n} (not AUTO CDC: {self.skipped})")
        spec, want = self.digests(v, tables)
        t0 = self.clock()
        stamp = (getattr(v, "written_at", {}) or {}).get(n)
        written = t0 if stamp is None else stamp
        polls = poll_s = 0
        while True:
            p0 = self.clock()
            got, missing = self.hot_digests(v, spec)
            poll_s, polls = self.clock() - p0, polls + 1
            diff = sorted([f"{t} {g}" for (t, g) in set(want) | set(got) if got.get((t, g)) != want.get((t, g))]
                          + [f"{t} (not made)" for t in missing])
            if not diff or self.clock() - t0 > self.wait_s:
                break
            self.sleep(self.every_s)
        now = self.clock()
        row = {"round": n, "caught_up": not diff, "latency_s": round(now - written, 1),
               "first_poll_s": round(t0 - written, 1), "wait_s": round(now - t0, 1), "poll_s": round(poll_s, 1), "tables": len(tables),
               "differs": diff[:10], "latency_from": "written" if stamp is not None else "first poll (no stamp)"}
        return {**row, "bound": "upper"} if not diff and polls == 1 else row

    def teardown(self) -> list:
        """Stop the hot pipeline, check no update is active, delete it; drop the hot silver schema and the code
        folder (keep: only stopped and checked). Done once it succeeds (a call after does nothing; one after a
        failure tries again). What it did, a line each (also in self.lines). [x]"""
        if self.torn:
            return []
        from lfc_change_source import jobs, pipeline
        pid, out = self.made["pipeline"], []
        if self.keep and not pid:
            self.torn = True
            return []
        if pid:   # each step's thing forgotten once done: a retry after a partial teardown goes on from there
            pipeline.stop(self.api, pid)
            self.api.poll_until(lambda: pipeline.get(self.api, pid),
                                lambda p: p.get("state") in ("IDLE", "FAILED"), every=10, timeout=900)
            u = pipeline.newest_update(self.api, pid)
            st = pipeline.get_update(self.api, pid, u).get("state") if u else ""
            if st in ACTIVE:
                raise RuntimeError(f"hot pipeline {pid}: update {u} still {st} after stop; not deleted")
            if self.keep:
                out.append(f"stopped hot pipeline {pid}; kept with {self.made['schema']} and {self.made['folder']} "
                           "(vm's --cleanup doesn't remove them)")
                self.torn = True
                self.lines += out
                return out
            pipeline.delete(self.api, pid)
            self.made["pipeline"] = None
            out.append(f"stopped and deleted hot pipeline {pid}")
            self.lines.append(out[-1])
        if self.made["schema"]:
            self.wh.sql(f"DROP SCHEMA IF EXISTS {self.made['schema']} CASCADE").collect()
            out.append(f"dropped {self.made['schema']}")
            self.lines.append(out[-1])
            self.made["schema"] = None
        if self.made["folder"]:
            jobs.delete_folder(self.api, self.made["folder"])
            out.append(f"removed {self.made['folder']}")
            self.lines.append(out[-1])
            self.made["folder"] = None
        self.torn = True
        return out

    def teardown_quietly(self) -> list:
        """teardown, its failure a line too (in self.lines; the caller's cleanup goes on)."""
        try:
            return self.teardown()
        except Exception as x:  # noqa: BLE001 -- said; the run's own cleanup still runs
            line = f"teardown failed: {type(x).__name__}: {str(x)[:300]}"
            self.lines.append(line)
            return [line]

    def result(self) -> dict:
        """The check for a results line: the pipelines, every round's row, round 1 apart (build: the snapshot and its
        first changes), round 2 the warm round, the steady rounds' median latency, ok (every round of the run checked
        and caught up), what the teardown did."""
        by = {r["round"]: r for r in self.rows}
        steady = [r["latency_s"] for k, r in by.items() if k >= 3 and r["caught_up"]]
        every = bool(self.last) and all(k in by for k in range(1, self.last + 1))
        return {"pipelines": self.pipelines, "rounds": self.rows, "build": by.get(1), "warm": by.get(2),
                "measured": {"latency_s": round(statistics.median(steady), 1) if steady else None,
                             "steady_rounds": len(steady)},
                "ok": not self.error and every and all(r["caught_up"] for r in self.rows),
                "teardown": list(self.lines), **({"error": self.error} if self.error else {})}


def _upload(api, base: str) -> None:
    from . import apply
    apply.upload(api, base, apply.code_files())
