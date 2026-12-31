"""lfc_flowthrough.conn_check: flowthrough_test's check on a real source (source: connection), part (d) test
(docs/flowthrough-parts.md). The config is deployed as it is (lfc_flowthrough.apply: real gateways on its
connections; hot-only: its hot pipelines reading their staging, no job; merge or hybrid: the land and silver jobs,
whose rounds this check runs in its process, as the jobs do: land and snapshots, silver, the digest check, then each
change round: land, silver, the digest check). Each round writes changes on the source and waits until silver equals
the source; the stage marks (MARKS) of the run are kept; then the deployment is stopped and removed.

    check = ConnCheck(config_text, w, session, runner, rounds=4)
    check.run()                     # apply, round 0 (the snapshot), rounds 1..rounds, teardown
    check.result()                  # {"rounds", "build", "warm", "measured", "ok", "changes", "teardown"}

Reads go through the UC connection (remote_query on the warehouse: what serverless sees): the tenants' columns,
keys and identity columns, then each round's expected state, every (tenant, table) as one count and digest
(lfc_medallion.checksum, rendered from the source's column types). Writes can't go through a UC connection
(remote_query only reads), so they go through the source's SQL command (lfc_source_contract.srcsql.Runner: a
contract's sql_cmd, or SRC_SQL), SQL Server only so far.

Each round's changes touch only rows the check inserted itself, in an id range above every key there before (the
start's largest key + 1,000,000): round r inserts CHANGE_ROWS rows a (tenant, table) (copies of its first row, the key
replaced), updates the rows of round r-1 (a numeric column + 1), and deletes the first row of round r-2, so by round 3
each table has had an insert, an update and a delete. A table whose key isn't one integer column, or that is empty,
isn't changed (still compared). The teardown deletes the check's rows from the source last, whatever happened.

Assumed: nothing else writes the tenants' tables during the run (the expected state is read from the source after
each round's writes). Columns of a type the digest can't render on both sides (binary, xml, spatial, rowversion,
uniqueidentifier, sql_variant) are left out of the digest, said in result()["not_compared"].
"""
from __future__ import annotations

import json
import statistics
import time

from . import hot
from . import job
from . import rounds as fr

CHANGE_ROWS = 3   # rows a (tenant, table) inserted each round
ID_GAP = 1_000_000   # the check's ids start this far above the largest key there before
MIN_ROUNDS = 3   # round 3 is the first with a delete
# the stage marks a run writes (stage_check's stage-expectations.yaml names them), in the order a run makes them
MARKS = ("start", "plan_ok", "schema_done", "gateways_up", "code_up", "applied", "snapshot_landed", "silver1", "check1",
         "churned", "landed_c1", "silver2", "check2", "rounds_end", "removed")
# apply's timings (its parts, seconds) -> the marks after each, in the order apply makes them. applied is apply's
# real end (the clock when it returns): the hot pipelines' start and wait and the jobs fall between code_up and it.
APPLY_MARKS = (("plan_ok", ("plan_check_s",)), ("schema_done", ("schemas_s", "change_log_s")),
               ("gateways_up", ("gateways_up_s",)), ("code_up", ("code_s",)))
CHUNK = 40   # (tenant, table) pairs a remote_query UNION ALL
NOT_MADE = ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND")
FAILED = "lfc-change-failed "   # a table's changes that failed print this (its TRY/CATCH), then the error

# SQL Server type -> lfc_medallion.checksum's column type; None: not compared (no rendering both sides agree on)
TYPES = {"tinyint": "tinyint", "smallint": "smallint", "int": "int", "bigint": "bigint", "bit": "boolean",
         "decimal": "decimal", "numeric": "decimal", "money": "decimal", "smallmoney": "decimal",
         "float": "double", "real": "real", "date": "date", "datetime": "timestamp", "datetime2": "timestamp",
         "smalldatetime": "timestamp", "datetimeoffset": "timestamptz", "time": "time",
         "char": "char", "nchar": "char", "varchar": "text", "nvarchar": "text", "text": "text", "ntext": "text",
         "binary": None, "varbinary": None, "image": None, "timestamp": None, "rowversion": None, "xml": None,
         "geography": None, "geometry": None, "hierarchyid": None, "uniqueidentifier": None, "sql_variant": None}
NUMERIC = ("smallint", "int", "bigint", "decimal", "numeric", "money", "smallmoney", "float", "real")
INT_KEYS = ("int", "bigint")


def columns_sql(tenants: list, tables: list) -> str:
    """SQL Server: every column of the tenants' tables: schema, table, ordinal, name, type, scale, max_length (in
    characters, -1 for max), is_identity, is_computed, is_pk (in the primary key) and pk_columns (its column count)."""
    lit = lambda xs: ", ".join("N'" + x.replace("'", "''") + "'" for x in xs)   # noqa: E731
    return ("SELECT s.name, t.name, c.column_id, c.name, ty.name, c.scale, CASE WHEN c.max_length = -1 THEN -1 "
            "WHEN ty.name IN ('nchar', 'nvarchar') THEN c.max_length / 2 ELSE c.max_length END, c.is_identity, "
            "c.is_computed, CASE WHEN ic.column_id IS NULL THEN 0 ELSE 1 END, "
            "(SELECT COUNT(*) FROM sys.index_columns k WHERE k.object_id = t.object_id AND k.index_id = pk.index_id) "
            "FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id "
            "JOIN sys.columns c ON c.object_id = t.object_id JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
            "LEFT JOIN sys.indexes pk ON pk.object_id = t.object_id AND pk.is_primary_key = 1 "
            "LEFT JOIN sys.index_columns ic ON ic.object_id = t.object_id AND ic.index_id = pk.index_id "
            "AND ic.column_id = c.column_id "
            f"WHERE s.name IN ({lit(tenants)}) AND t.name IN ({lit(tables)})")


def layout(rows: list) -> dict:
    """{(tenant, table): {"columns": [{name, type, scale, length}] (checksum's, in order, comparable ones only),
    "skipped": [names], "all": [insertable column names], "key": name or None (one integer key column), "identity":
    bool, "bump": a numeric non-key column or None}} from columns_sql's rows."""
    out = {}
    for r in sorted(rows, key=lambda r: (r[0], r[1], int(r[2]))):
        s, t, _, name, ty, scale, length, ident, computed, is_pk, pk_cols = r
        ty, ident, computed, is_pk = str(ty).lower(), _b(ident), _b(computed), _b(is_pk)
        x = out.setdefault((s, t), {"columns": [], "skipped": [], "all": [], "key": None, "identity": False,
                                    "bump": None, "keys": []})
        kind = TYPES.get(ty, "text")
        if kind is None:
            x["skipped"].append(name)
        else:
            c = {"name": name, "type": kind}
            if kind == "decimal":
                c["scale"] = 4 if ty in ("money", "smallmoney") else int(scale or 0)
            if kind in ("text", "char") and length not in (None, -1, "-1"):
                c["length"] = int(length)
            x["columns"].append(c)
        if not computed and ty not in ("timestamp", "rowversion"):
            x["all"].append(name)
        if is_pk:
            x["keys"].append((name, ty, int(pk_cols or 0), ident))
        elif x["bump"] is None and ty in NUMERIC and not ident and not computed:
            x["bump"] = name
    for x in out.values():
        k = x.pop("keys")
        if len(k) == 1 and k[0][2] == 1 and k[0][1] in INT_KEYS:
            x["key"], x["identity"] = k[0][0], bool(k[0][3])
    return out


def _b(v) -> bool:
    return str(v).lower() in ("1", "true")


def _q(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def round_ids(base: int, r: int) -> list:
    """The ids round r (1..) inserts in a table whose check range starts above base."""
    return [base + (r - 1) * CHANGE_ROWS + k for k in range(1, CHANGE_ROWS + 1)]


def changes_sql(tenant: str, table: str, x: dict, base: int, r: int) -> str:
    """Round r's changes in one (tenant, table), in a TRY/CATCH (a failure prints FAILED and the error, the other
    tables' changes go on): CHANGE_ROWS copies of its first row (key below base) with round r's ids, round r-1's rows'
    bump column + 1, round r-2's first row deleted. Empty when it has no integer key."""
    k = x["key"]
    if not k:
        return ""
    rel, key = f"{_q(tenant)}.{_q(table)}", _q(k)
    cols = [c for c in x["all"] if c != k]
    ins = (f"INSERT INTO {rel} ({', '.join([key] + [_q(c) for c in cols])}) SELECT v.id"
           + "".join(f", s.{_q(c)}" for c in cols)
           + f" FROM (SELECT TOP (1) * FROM {rel} WHERE {key} <= {base} ORDER BY {key}) s CROSS JOIN (VALUES "
           + ", ".join(f"({i})" for i in round_ids(base, r)) + ") v(id);")
    if x["identity"]:
        ins = f"SET IDENTITY_INSERT {rel} ON; {ins} SET IDENTITY_INSERT {rel} OFF;"
    body = [ins]
    if r >= 2 and x["bump"]:
        b = _q(x["bump"])
        body.append(f"UPDATE {rel} SET {b} = {b} + 1 WHERE {key} IN ({', '.join(map(str, round_ids(base, r - 1)))});")
    if r >= 3:
        body.append(f"DELETE FROM {rel} WHERE {key} = {round_ids(base, r - 2)[0]};")
    tag = f"{tenant}.{table}".replace("'", "''")
    off = f" SET IDENTITY_INSERT {rel} OFF;" if x["identity"] else ""
    return (f"BEGIN TRY {' '.join(body)} END TRY BEGIN CATCH{off} PRINT '{FAILED}{tag}: ' + ERROR_MESSAGE(); "
            "END CATCH;")


def cleanup_sql(tenant: str, table: str, x: dict, base: int, rounds: int) -> str:
    """The check's rows deleted from one (tenant, table): its whole id range."""
    if not x["key"]:
        return ""
    k = _q(x["key"])
    return (f"DELETE FROM {_q(tenant)}.{_q(table)} WHERE {k} > {base} AND {k} <= {base + rounds * CHANGE_ROWS};")


def failed(text: str) -> list:
    """The tables whose changes failed, from the source command's output: [(tenant.table, error)]."""
    out = []
    for line in text.splitlines():
        i = line.find(FAILED)
        if i >= 0:
            what, _, err = line[i + len(FAILED):].partition(": ")
            out.append((what.strip(), err.strip()[:200]))
    return out


class ConnCheck:
    def __init__(self, config, w, session, runner, rounds: int = 4, keep: bool = False, wait_s: float = 900,
                 snapshot_wait_s: float = 1800, every_s: float = 15, out=print, clock=time.time, sleep=time.sleep):
        """config: the flowthrough config (YAML text); w: a signed-in WorkspaceClient (apply's); session: the
        warehouse; runner(sql, database) -> output: the source's SQL command (srcsql.Runner); rounds: rounds of
        changes after the snapshot (MIN_ROUNDS or more); keep: stop the deployment, don't remove it; wait_s: how long
        a round may take to show in silver (snapshot_wait_s: round 0's)."""
        if rounds < MIN_ROUNDS:
            raise ValueError(f"ConnCheck: rounds {rounds}: {MIN_ROUNDS} or more (round 3 is the first delete)")
        self.config, self.w, self.session, self.runner = config, w, session, runner
        self.rounds, self.keep, self.wait_s, self.snapshot_wait_s = rounds, keep, wait_s, snapshot_wait_s
        self.every_s, self.out, self.clock, self.sleep = every_s, out, clock, sleep
        self.d = None
        self.tables: dict = {}   # (tenant, table) -> layout
        self.base: dict = {}     # (tenant, table) -> the largest key there before + ID_GAP
        self.rows, self.changes, self.lines, self.error = [], [], [], None
        self.applied = self.written = self.torn = False
        self.jobs: list | None = None   # apply's jobs (land, silver), the plan's until apply recorded them; None before
        self.marks: dict = {}    # stage marks (MARKS): each one's epoch, the first time it's set
        self.timings: dict = {}  # apply's parts, seconds (apply's timings dict)
        self.pumps: list = []    # each silver round here: its mark and seconds
        self.gone = False        # apply.remove ran (the removed mark)
        self.down = False        # apply.stop ran (keep)
        self.dirty = False       # the check's rows were not all deleted from the source

    def mark(self, name: str, at: float | None = None) -> None:
        """A stage mark: its epoch the first time it's set (a later round's doesn't move it)."""
        if name not in self.marks:
            self.marks[name] = self.clock() if at is None else at

    # -- the deployment
    def deploy(self) -> None:
        """apply(yes=True): the gateways up, the jobs made (merge and hybrid), the hot pipelines started on their staging
        (hot.hot_wait, hot-only), the record read back. Refused unless the plan is one refusals() allows. [x]"""
        from . import apply
        c = apply.settings(self.config)
        p = apply._plan_mod().plan(apply._plan_mod().load(self.config))
        why = refusals(p)
        if why:
            raise ValueError("ConnCheck: " + "; ".join(why))
        self.jobs = apply.jobs_of(p)   # the plan's; the record's once apply has made them (a deployment with them runs its rounds here)
        self.applied = True   # from here a teardown removes what apply recorded, even after a failure
        t0 = self.clock()
        try:
            apply.apply(self.config, self.w, self.session, yes=True, out=self.out, hot_wait_s=self.snapshot_wait_s,
                        timings=self.timings)
        finally:   # the parts apply got through: marks, a failed apply's too
            at = t0
            for name, keys in APPLY_MARKS:
                if any(k not in self.timings for k in keys):
                    break
                at += sum(float(self.timings[k]) for k in keys)
                self.mark(name, at)
        self.mark("applied")
        rows = apply.mine(self.session, c)
        dep = next((r["detail"] for r in rows if r["kind"] == "deploy"), None)
        if not dep or dep.get("complete") is False:
            raise RuntimeError("ConnCheck: apply recorded no complete deployment")
        self.d = dep["deploy"]
        if "jobs" in self.d:   # what apply recorded for this deployment (land and silver when it has jobs)
            self.jobs = list(self.d["jobs"])

    def connection_of(self, tenant: str) -> str:
        return next(g["connection"] for g in self.d["gateways"] if tenant in g["tenants"])

    def remote(self, conn: str, q: str) -> list:
        """q on the source through the UC connection conn (remote_query, its arguments bound)."""
        return [tuple(r) for r in self.session.sql("SELECT * FROM remote_query(:conn, database => :db, query => :q)",
                                                   {"conn": conn, "db": self.d["database"], "q": q}).collect()]

    def by_connection(self) -> dict:
        """{connection: [tenants]} of the deployment's gateways."""
        out = {}
        for g in self.d["gateways"]:
            out.setdefault(g["connection"], []).extend(g["tenants"])
        return out

    def read_layout(self) -> None:
        """Each (tenant, table)'s columns, key and identity (columns_sql through its connection), and its id range's
        base (its largest key + ID_GAP). [x]"""
        flows = sorted(self.d["tables"])
        absent = {tuple(k) for k in self.d.get("absent") or []}
        tenant_of = {t.lower(): t for g in self.d["gateways"] for t in g["tenants"]}   # the config's spelling, always:
        table_of = {x.lower(): x for x in flows}                                     # the silver tables are named so
        fix = lambda k: (tenant_of.get(k[0].lower(), k[0]), table_of.get(k[1].lower(), k[1]))   # noqa: E731
        for conn, tenants in self.by_connection().items():
            got = layout(self.remote(conn, columns_sql(tenants, flows)))
            self.tables.update({fix(k): v for k, v in got.items() if fix(k) not in absent})
        keyed = sorted(k for k, x in self.tables.items() if x["key"])
        for conn, tenants in self.by_connection().items():
            mine = [k for k in keyed if k[0] in tenants]
            for i in range(0, len(mine), CHUNK):
                q = " UNION ALL ".join(f"SELECT N'{t}' AS s, N'{x}' AS t, ISNULL(MAX(CAST({_q(self.tables[(t, x)]['key'])} "
                                       f"AS bigint)), 0) AS m FROM {_q(t)}.{_q(x)}" for t, x in mine[i:i + CHUNK])
                for s, t, m in self.remote(conn, q):
                    self.base[fix((s, t))] = int(m) + ID_GAP

    # -- the deployment's rounds (merge and hybrid: the jobs' work, run here as the driver runs it)
    def land(self, mark: str | None = None) -> None:
        """Each gateway's change files into the change log (rounds.land)."""
        job.run(self.w, self.session, self.d, "land")
        if mark:
            self.mark(mark)

    def snapshot_all(self) -> None:
        """Land and copy the staged snapshots, round after round, until every (tenant, table) is copied: the
        snapshot_landed mark. Refused after snapshot_wait_s. [x]"""
        tenants = [t for g in self.d["gateways"] for t in g["tenants"]]
        want = set(fr.pairs(self.d, tenants))
        t0 = self.clock()
        while True:
            self.land()
            job.run(self.w, self.session, self.d, "snapshots")
            missing = sorted(want - set(fr.done(self.session, self.d)))
            if not missing:
                break
            if self.clock() - t0 > self.snapshot_wait_s:
                raise RuntimeError(f"snapshots not copied after {self.snapshot_wait_s:.0f} s: "
                                   f"{', '.join(f'{t}.{x}' for t, x in missing[:5])}")
            self.sleep(self.every_s)
        self.mark("snapshot_landed")

    def silver(self, mark: str, n: int | None = None) -> None:
        """One silver round over the deployment's tables (rounds.silver: snapshots first); the mark when it ends (its
        first time only). n: the change round it belongs to (None: a catch-up pass in wait())."""
        got = job.run(self.w, self.session, self.d, "silver")
        if got.get("missing"):
            raise RuntimeError(f"silver round: {got.get('why')} (first: {got.get('first_missing')})")
        self.mark(mark)
        self.pumps.append({"round": n, "mark": mark, "silver_s": got.get("silver_s"), "moves": got.get("moves")})

    # -- digests
    def source_digests(self) -> dict:
        """{(tenant, table): (rows, digest)} on the source, through each tenant's connection. [x]"""
        from lfc_medallion import checksum
        out = {}
        for conn, tenants in self.by_connection().items():
            mine = sorted(k for k in self.tables if k[0] in tenants and self.tables[k]["columns"])
            for i in range(0, len(mine), CHUNK):
                q = " UNION ALL ".join(checksum.query(self.tables[(t, x)]["columns"], "sqlserver", f"{_q(t)}.{_q(x)}",
                                                      label=f"{t}|{x}") for t, x in mine[i:i + CHUNK])
                for g, n, dg in self.remote(conn, q):
                    t, _, x = str(g).partition("|")
                    out[(t, x)] = (int(n), int(dg or 0))
        return out

    def spec_of(self, table: str) -> list:
        """A table name's checksum columns: the first tenant's (the n:1 silver holds every tenant's in one)."""
        return next(self.tables[k]["columns"] for k in sorted(self.tables) if k[1] == table)

    def silver_digests(self) -> tuple:
        """({(tenant, table): (rows, digest)}, [tables not made yet]) in the deployment's silver, by _source. [x]"""
        from lfc_medallion import checksum
        cat, sch = hot._q(self.d["catalog"]), hot._q(self.d["silver"])
        got, missing = {}, []
        for x in sorted({t for _, t in self.tables}):
            rel = f"{cat}.{sch}.{hot._q(x)}"
            try:
                rows = self.session.sql(checksum.query(self.spec_of(x), "databricks", rel, by="_source")).collect()
            except Exception as e:  # noqa: BLE001 -- a table its first update hasn't made yet
                if not any(w in str(e) for w in NOT_MADE):
                    raise
                missing.append(x)
                continue
            for g, n, dg in rows:
                got[(str(g).split(".", 1)[-1], x)] = (int(n), int(dg or 0))
        return got, missing

    def wait(self, n: int, written: float, want: dict, wait_s: float, silver_mark: str = "silver2") -> dict:
        """Round n's row: silver polled until it equals want (no pair missing, differing or extra) or wait_s. A
        deployment with jobs runs its land and silver again between polls (a gateway's changes not staged yet land on
        the next pass; a catch-up pass counts in the check stage, as the lag it is); one with hot pipelines waits for
        them to catch up."""
        t0, polls = self.clock(), 0
        while True:
            got, missing = self.silver_digests()
            polls += 1
            diff = sorted([f"{t}.{x}" for k in set(want) | set(got) if got.get(k) != want.get(k) for t, x in [k]]
                          + [f"{x} (not made)" for x in missing])
            if not diff or self.clock() - t0 > wait_s:
                break
            if self.jobs:
                self.sleep(self.every_s)
                self.land()
                self.silver(silver_mark)   # a catch-up pass: its round is None in pumps
            else:
                self.sleep(self.every_s)
        now = self.clock()
        row = {"round": n, "caught_up": not diff, "latency_s": round(now - written, 1), "wait_s": round(now - t0, 1),
               "pairs": len(want), "differs": diff[:10]}
        return {**row, "bound": "upper"} if not diff and polls == 1 else row

    # -- rounds
    def write(self, r: int) -> dict:
        """Round r's changes on the source, one batch a tenant: what was changed and what failed. [x]"""
        made, bad = 0, []
        by = {}
        for (t, x), info in sorted(self.tables.items()):
            s = changes_sql(t, x, info, self.base.get((t, x), 0), r)
            if s and info["key"] and (t, x) in self.base:
                by.setdefault(t, []).append(s)
                made += 1
        for t, stmts in by.items():
            self.written = True
            bad += failed(self.runner("SET NOCOUNT ON; " + "\n".join(stmts), self.d["database"]))
        row = {"round": r, "tables": made, "failed": [list(b) for b in bad[:20]], "failed_count": len(bad)}
        self.changes.append(row)
        return row

    def run(self) -> dict:
        """apply, round 0 (the snapshot in silver), rounds 1..rounds (changes, then silver caught up), teardown (also
        after a failure). A merge or hybrid deployment lands and runs its silver round itself at each step, so the
        stage marks (MARKS) follow the driver's: the first change round's marks are kept. result()."""
        self.mark("start", self.clock())
        try:
            self.deploy()
            self.read_layout()
            if not self.tables:
                raise ValueError("ConnCheck: none of the tables is in the tenants' schemas on the source")
            tenants = [t for g in self.d["gateways"] for t in g["tenants"]]
            have = {(t.lower(), x.lower()) for t, x in self.tables}   # SQL Server names: case-insensitive
            gone = sorted(k for k in fr.pairs(self.d, tenants) if (k[0].lower(), k[1].lower()) not in have)
            if gone:
                raise RuntimeError("the deployment's tables the source doesn't have: "
                                   + ", ".join(f"{t}.{x}" for t, x in gone[:5]))
            t_snap = self.clock()
            if self.jobs:
                self.snapshot_all()
                self.silver("silver1", 0)
            want = self.source_digests()
            left = max(0.0, self.snapshot_wait_s - (self.clock() - t_snap))   # one budget for round 0, not two
            self.rows.append(self.wait(0, self.clock(), want, left, "silver1"))
            if self.rows[-1]["caught_up"]:
                self.mark("check1")
            self.out(f"round 0 (snapshot): {'caught up' if self.rows[-1]['caught_up'] else 'NOT caught up'}")
            if not self.rows[-1]["caught_up"]:
                raise RuntimeError(f"snapshot not in silver after {self.snapshot_wait_s:.0f} s: "
                                   f"{', '.join(self.rows[-1]['differs'])}")
            for r in range(1, self.rounds + 1):
                ch = self.write(r)
                written = self.clock()
                new = self.source_digests()
                self.mark("churned")   # after the writes and their digest read: land_1 is the land alone
                moved = sum(new.get(k) != want.get(k) for k in set(new) | set(want))
                ch["pairs_changed"] = moved
                if not moved:
                    raise RuntimeError(f"round {r}: the source didn't change ({ch['failed_count']} table(s) failed)")
                want = new
                if self.jobs:
                    self.land("landed_c1")
                    self.silver("silver2", r)
                self.rows.append(self.wait(r, written, want, self.wait_s))
                row = self.rows[-1]
                if row["caught_up"]:
                    self.mark("check2")
                self.out(f"round {r}: {moved} (tenant, table) pair(s) changed; silver "
                         f"{'caught up' if row['caught_up'] else 'NOT caught up'} {row['latency_s']}s after the writes")
                if not row["caught_up"]:
                    raise RuntimeError(f"round {r}: silver not caught up after {self.wait_s:.0f} s: "
                                       f"{', '.join(row['differs'])}")
        except Exception as e:
            self.error = f"{type(e).__name__}: {str(e)[:300]}"
            raise
        finally:
            self.mark("rounds_end")   # the rounds' end, a failed one's too: the remove stage starts here
            for line in self.teardown():
                self.out(f"teardown: {line}")
        return self.result()

    def teardown(self) -> list:
        """The deployment stopped (keep) or removed (apply.remove, delete=True: hot pipelines stopped idle, then
        deleted, gateways, schemas), then the check's rows deleted from the source; each step said, a failure too
        (the next one still runs). Once. [x]"""
        if self.torn:
            return []
        self.torn = True
        from . import apply
        out = []
        if self.applied:
            try:
                if self.keep:
                    apply.stop(self.config, self.w, self.session, out=out.append)
                    self.down = True
                else:
                    apply.remove(self.config, self.w, self.session, delete=True, out=out.append)
                    self.gone = True
                    self.mark("removed")   # before the source's rows go: the remove stage is apply's own
            except Exception as e:  # noqa: BLE001 -- said; the source's rows still go
                out.append(f"{'stop' if self.keep else 'remove'} failed: {type(e).__name__}: {str(e)[:300]}")
        if self.written:
            by = {}
            for (t, x), info in sorted(self.tables.items()):
                s = cleanup_sql(t, x, info, self.base.get((t, x), 0), self.rounds) if (t, x) in self.base else ""
                if s:
                    by.setdefault(t, []).append(s)
            for t, stmts in by.items():
                try:
                    self.runner("SET NOCOUNT ON; " + "\n".join(stmts), self.d["database"])
                    out.append(f"deleted the check's rows from {len(stmts)} table(s) of {t} on the source")
                except Exception as e:  # noqa: BLE001
                    self.dirty = True
                    out.append(f"source rows of {t} not deleted: {type(e).__name__}: {str(e)[:300]}")
        self.lines += out
        return out

    def times_text(self) -> str:
        """The marks as a times file (stage_check's reading: <mark> <hh:mm:ss> <epoch>), in MARKS order."""
        return "".join(f"{k} {time.strftime('%H:%M:%S', time.gmtime(self.marks[k]))} {self.marks[k]:.1f}\n"
                       for k in MARKS if k in self.marks)

    def result(self) -> dict:
        """The check for a results line: every round's row (round 0 the snapshot, round 1 warm, the rest steady),
        the steady rounds' median latency, ok (every round checked and caught up), the changes, what wasn't compared
        or changed, the teardown, the stage marks and the silver rounds' seconds (merge and hybrid)."""
        by = {r["round"]: r for r in self.rows}
        steady = [r["latency_s"] for k, r in by.items() if k >= 2 and r["caught_up"]]
        every = all(k in by for k in range(0, self.rounds + 1))
        return {"rounds": self.rows, "build": by.get(0), "warm": by.get(1),
                "measured": {"latency_s": round(statistics.median(steady), 1) if steady else None,
                             "steady_rounds": len(steady)},
                "ok": not self.error and every and all(r["caught_up"] for r in self.rows)
                and (self.down if self.keep else self.gone) and not self.dirty,   # a failed stop, remove or cleanup is not clean
                "changes": self.changes,
                "not_compared": {f"{t}.{x}": v["skipped"] for (t, x), v in sorted(self.tables.items()) if v["skipped"]},
                "not_changed": sorted(f"{t}.{x}" for (t, x), v in self.tables.items() if not v["key"]),
                "teardown": list(self.lines), "marks": dict(self.marks), "pumps": list(self.pumps),
                "jobs": list(self.jobs or []), **({"error": self.error} if self.error else {})}


def refusals(p) -> list:
    """Why a config's plan can't run the check: not SQL Server, not the gateway route, no tenant, or a hot-only plan
    with fewer than two tenants (n:1). A plan with jobs (merge, hybrid) runs with one tenant or more. [x]"""
    out = []
    if (p.settings.type or "").lower() not in ("", "sqlserver"):
        out.append(f"source {p.settings.type}: the check writes SQL Server only so far")
    if p.settings.route != "gateway":
        out.append(f"transport {p.settings.route}: the check runs the gateway route")
    if not p.tenants:
        out.append("no tenants")
    hot_only = bool(p.hot) and not p.jobs
    if hot_only and len(p.tenants) < 2:
        out.append(f"{len(p.tenants)} tenant(s): a hot-only deployment needs two or more (n:1)")
    if not p.jobs and not p.hot:
        out.append("no jobs and no hot pipelines: nothing to test")
    return out


def dumps(x) -> str:
    return json.dumps(x, default=str)
