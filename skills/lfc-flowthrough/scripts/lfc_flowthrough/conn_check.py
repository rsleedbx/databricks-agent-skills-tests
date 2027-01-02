"""lfc_flowthrough.conn_check: flowthrough_test's check on a real source (source: connection), part (d) test
(docs/flowthrough-parts.md). The config is deployed as it is (lfc_flowthrough.deploy: real gateways on its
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
isn't changed (still compared). The teardown deletes the check's rows from the source last, whatever happened; with
keep they stay (the kept silver has them, so the two agree) and the teardown prints the statements that remove them.

A mixed deployment (tenants on more than one landing, the record's "landings"): each tenant's writes, digests and rows
are read through its own landing's connection, database and silver (the union view filtered by _source); the rounds
wait per tenant and the run's claims are in result() (claims). A held landing (flowthrough_test.hold) has its producer
stopped for its rounds (deploy.hold_landing).

Assumed: nothing else writes the tenants' tables during the run (the expected state is read from the source after
each round's writes). Columns of a type the digest can't render on both sides (binary, xml, spatial, rowversion,
uniqueidentifier, sql_variant) are left out of the digest, said in result()["not_compared"].
"""
from __future__ import annotations

import json
import re
import statistics
import time
from concurrent import futures

import yaml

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
EXTRA_PASSES = 10   # a mixed round's silver rounds after its change round, at most, when a Debezium landing has something new
                    # (its delivery lagging, a snapshot streaming in); a CDC gateway's round has no cap (its land every poll, wait_s binds)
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
    # every column aliased: remote_query needs named columns (B7)
    return ("SELECT s.name AS sch, t.name AS tbl, c.column_id AS ord, c.name AS col, ty.name AS typ, c.scale AS scale, "
            "CASE WHEN c.max_length = -1 THEN -1 WHEN ty.name IN ('nchar', 'nvarchar') THEN c.max_length / 2 "
            "ELSE c.max_length END AS max_len, c.is_identity AS is_identity, c.is_computed AS is_computed, "
            "CASE WHEN ic.column_id IS NULL THEN 0 ELSE 1 END AS is_pk, "
            "(SELECT COUNT(*) FROM sys.index_columns k WHERE k.object_id = t.object_id AND k.index_id = pk.index_id) "
            "AS pk_columns "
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


VERSION_LINE = "lfc-ct-version: "   # the write batches print the source's change-tracking version after their writes (PRINT)


def version_of(text: str):
    """The change-tracking version a write batch printed (VERSION_LINE), or None when its output has none."""
    m = re.search(re.escape(VERSION_LINE) + r"(\d+)", text or "")
    return int(m.group(1)) if m else None


def digest_union(items: list, engine: str) -> str:
    """One statement of checksum.query per item, UNION ALL: items [(label, columns, relation[, where])]. On the source
    (engine sqlserver) the label is a constant column (table|member); on Databricks (silver) the rows group by _source
    and the label is prefixed to it (label|_source), so both read as label|member rows."""
    from lfc_medallion import checksum
    parts = []
    for item in items:
        label, columns, rel = item[:3]
        where = item[3] if len(item) > 3 else ""
        if engine == "databricks":
            by = f"concat('{label.replace(chr(39), chr(39) * 2)}|', _source)"
            parts.append(checksum.query(columns, engine, rel, where=where, by=by))
        else:
            parts.append(checksum.query(columns, engine, rel, label=label))
    return " UNION ALL ".join(parts)


def source_in(labels) -> str:
    """_source IN ('<member label>', ...): the silver rows of some tenants (quotes doubled)."""
    return "_source IN (" + ", ".join("'" + x.replace("'", "''") + "'" for x in sorted(labels)) + ")"


def leak_union(items: list) -> str:
    """One statement over (label, relation, where) items: each label's rows per _source (COUNT(*) AS n), UNION ALL, the
    label then _source as g (label|_source): the rows a landing's table holds for the tenants of the other landings."""
    return " UNION ALL ".join(f"SELECT concat('{label.replace(chr(39), chr(39) * 2)}|', _source) AS g, COUNT(*) AS n "
                              f"FROM {rel} WHERE {where} GROUP BY _source" for label, rel, where in items)


def union_rows(items: list, build, run, engine: str) -> tuple:
    """(rows, missing): build(part) is one statement over a chunk of items (CHUNK a statement), run (sql) -> rows. On
    Databricks an item whose silver table isn't made yet (NOT_MADE) is run alone and listed in missing (by its label);
    the rest of its chunk still counts. The one builder of the source's and silver's reads."""
    rows, missing = [], []
    for i in range(0, len(items), CHUNK):
        part = items[i:i + CHUNK]
        try:
            rows += [tuple(r) for r in run(build(part))]
        except Exception as e:  # noqa: BLE001 -- a silver table not made yet; any other error raises
            if engine != "databricks" or not any(w in str(e) for w in NOT_MADE):
                raise
            for item in part:
                try:
                    rows += [tuple(r) for r in run(build([item]))]
                except Exception as e2:  # noqa: BLE001
                    if not any(w in str(e2) for w in NOT_MADE):
                        raise
                    missing.append(item[0])
    return rows, missing


def digest_rows(engine: str, items: list, run) -> tuple:
    """(rows, missing) of digest_union over items (union_rows): the (label|member, rows, digest) rows, and the items
    whose silver table isn't made yet. The one digest builder for the source and silver."""
    return union_rows(items, lambda part: digest_union(part, engine), run, engine)


def history_touched(tables: dict, base: dict, r: int, failed: set) -> dict:
    """{(tenant, table, key): 1}: the keys round r updated (round r-1's rows, in a table with a bump column: from round 2)
    and deleted (round r-2's first row: from round 3) in each (tenant, table) whose writes didn't fail (failed: the
    "tenant.table" tags). Each one closes one version of its key: the same ids changes_sql writes."""
    out = {}
    for (t, x), info in tables.items():
        if not info["key"] or (t, x) not in base or f"{t}.{x}" in failed:
            continue
        if r >= 2 and info["bump"]:
            out.update({(t, x, k): 1 for k in round_ids(base[(t, x)], r - 1)})
        if r >= 3:
            out[(t, x, round_ids(base[(t, x)], r - 2)[0])] = 1
    return out


def history_problems(expect: dict, before: dict, counts: dict, open_got: dict, silver: dict, missing: list,
                     two_open: list) -> list:
    """What a round's history disagrees with, one line each (pure). expect: {(tenant, table, key): the closed versions
    since the last check}; before, counts: {(tenant, table, key): (open, closed)} at the last check and now; open_got,
    silver: {(tenant, table): (rows, digest)} of the history's open versions and of silver; missing: tables whose
    history isn't made; two_open: the (tenant, table, key) with more than one open version."""
    out = [f"{k}: more than one open version" for k in sorted(two_open)]
    for k, n in sorted(expect.items()):
        gained = counts.get(k, (0, 0))[1] - before.get(k, (0, 0))[1]
        if gained != n:
            out.append(f"{k}: {gained} closed versions since the last check, {n} expected")
    for k in sorted(set(silver) | set(open_got), key=str):
        if open_got.get(k) != silver.get(k):
            out.append(f"{k}: history open versions {open_got.get(k)}, silver {silver.get(k)}")
    out += [f"{x}: history not made" for x in sorted(missing)]
    return out


SOURCE_ENGINES = {"sqlserver": "sqlserver"}   # a source type's checksum engine (SQL Server only so far)
STAGED_ROUTES = ("gateway", "integrated_cdc")   # the routes whose changes a gateway stages (a land job copies them)


def spawn_thread(fn, *args):
    """fn(*args) in a thread of its own, under the caller's trace span (a mixed round's silver pass, run while its tenants
    are polled): a future for its result. The default ConnCheck spawn; a test passes one that runs fn at once."""
    from lfc_change_source import tracing
    ex = futures.ThreadPoolExecutor(max_workers=1)
    fut = ex.submit(tracing.child(fn), *args)
    ex.shutdown(wait=False)   # the pass still runs to its end; the pool's thread goes with it
    return fut


def _test_section(config) -> dict:
    """flowthrough_test as given in the config text (a dict, or the YAML text): {} without one."""
    c = yaml.safe_load(config) if isinstance(config, str) else config
    return (c or {}).get("flowthrough_test") or {}


def breakdown(n: int, row: dict) -> str:
    """A mixed round's seconds, one line: each landing's setup steps (inputs, idle, refusals) and its round, then the
    once-only steps of the pass (barrier, relations, views). A landing that didn't run says idle or waiting."""
    parts = []
    for L in row.get("landings") or []:
        flag = "idle" if L.get("idle") else "waiting" if L.get("waiting") else ""
        keys = job.LANDING_STEPS if flag else (*job.LANDING_STEPS, "round_s")   # an idle or waiting landing's last round is old
        steps = [f"{k[:-2]} {L[k]:g}" for k in keys if L.get(k) is not None]
        if steps or flag:
            parts.append(" ".join([L["name"], *steps, *([flag] if flag else [])]))
    once = row.get("setup") or {}
    tail = ", ".join(f"{label} {once[k]:g}" for label, k in (("barrier", "barrier_s"), ("relations", "relations_s"),
                                                           ("views", "views_s")) if once.get(k) is not None)
    return f"round {n} steps: {'; '.join(parts) or 'none'}" + (f"; once: {tail}" if tail else "")


WAIT_S = 900            # a change round's wait to reach silver (flowthrough_test.wait_s)
SNAPSHOT_WAIT_S = 1800   # the snapshot's wait (flowthrough_test.snapshot_wait_s)


class ConnCheck:
    def __init__(self, config, w, session, runner, rounds: int = 4, keep: bool = False, wait_s: float = WAIT_S,
                 snapshot_wait_s: float = SNAPSHOT_WAIT_S, every_s: float = 15, out=print, clock=time.time, sleep=time.sleep,
                 profile: str | None = None, spawn=None):
        """config: the flowthrough config (YAML text); w: a signed-in WorkspaceClient (apply's); session: the
        warehouse; runner(sql, database) -> output: the source's SQL command (srcsql.Runner); rounds: rounds of
        changes after the snapshot (MIN_ROUNDS or more); keep: stop the deployment, don't remove it; wait_s: how long
        a round may take to show in silver (snapshot_wait_s: round 0's); profile: the laptop's CLI profile (apply's
        Debezium start signs in with it; None in a workspace); spawn(fn, *args) -> future: runs a mixed round's silver
        pass in the background while the tenants are polled (spawn_thread; a test passes one that runs at once)."""
        if rounds < MIN_ROUNDS:
            raise ValueError(f"ConnCheck: rounds {rounds}: {MIN_ROUNDS} or more (round 3 is the first delete)")
        self.config, self.w, self.session, self.runner = config, w, session, runner
        self.profile = profile
        self.rounds, self.keep, self.wait_s, self.snapshot_wait_s = rounds, keep, wait_s, snapshot_wait_s
        self.every_s, self.out, self.clock, self.sleep = every_s, out, clock, sleep
        self.d = None
        self.tables: dict = {}   # (tenant, table) -> layout
        self.base: dict = {}     # (tenant, table) -> the largest key there before + ID_GAP
        self.rows, self.changes, self.lines, self.error = [], [], [], None
        self.current_round = 0   # the round being run (0 the snapshot): the failed round's number, when one fails
        self.failed_round: int | None = None
        self.want: dict | None = None   # the source's digests the round expects (the final check reads silver against it)
        self.applied = self.written = self.torn = False
        self.jobs: list | None = None   # apply's jobs (land, silver), the plan's until apply recorded them; None before
        self.marks: dict = {}    # stage marks (MARKS): each one's epoch, the first time it's set
        self.timings: dict = {}  # apply's parts, seconds (apply's timings dict)
        self.pumps: list = []    # each silver round here: its mark and seconds
        self.gone = False        # deploy.remove ran (the removed mark)
        self.down = False        # deploy.stop ran (keep)
        self.dirty = False       # the check's rows were not all deleted from the source
        self.dbz = False         # debezium_zerobus: Debezium lands and snapshots; the round is silver alone (set by deploy)
        self.ct = True           # SQL Server change tracking capture: a gateway's cursor is the change version (deploy)
        self.versions: dict = {} # the last writes' change-tracking version per tenant (write)
        self.mixed = False       # tenants on more than one landing (the record's landings): per-tenant rows and claims
        self.test = _test_section(config)   # flowthrough_test as given: hold and faster (a mixed run's)
        self.held_landing: str | None = None   # the landing whose producer is stopped now (flowthrough_test.hold)
        self.waiting: set = set()   # the landings the last silver round skipped (its "waiting": snapshot not yet)
        self.leaked: list = []   # (tenant, landing, table, rows): a tenant's rows in a landing it doesn't land through
        self.leak_checks = 0     # the leak reads made (one at the end of each wait of a mixed run)
        self.runs: list = []     # each silver pass of a mixed run since the last wait's row: {landing: started, ended, seconds}
        self.last_runs: list = []   # wait()'s runs (the round's silver passes), read by the round for not_held_back
        self.poll_no = 0         # the polls made in a mixed run: the read order alternates (read_order)
        self.spawn = spawn or spawn_thread
        self.hist_rows: list = []   # each history claim's round: its keys expected, its problems (history_round)
        self.hist_counts: dict = {}   # the history's closed and open versions of the check's keys at the last claim
        self.hist_expect: dict = {}   # the closed versions each key gained since the last claim (rounds touched it)
        self.background: list = []   # the silver rounds started in the background (start): settled before the teardown
        self.applied_to: dict = {}   # each landing's newest positions its last silver round read (job.position_key)

    def mark(self, name: str, at: float | None = None) -> None:
        """A stage mark: its epoch the first time it's set (a later round's doesn't move it)."""
        if name not in self.marks:
            self.marks[name] = self.clock() if at is None else at

    # -- the deployment
    def deploy(self) -> None:
        """apply(yes=True): the gateways up, the jobs made (merge and hybrid), the hot pipelines started on their staging
        (hot.hot_wait, hot-only), the record read back. Refused unless the plan is one refusals() allows. [x]"""
        from . import deploy
        c = deploy.settings(self.config)
        p = deploy._plan_mod().plan(deploy._plan_mod().load(self.config))
        why = refusals(p)
        if why:
            raise ValueError("ConnCheck: " + "; ".join(why))
        self.jobs = deploy.jobs_of(p)   # the plan's; the record's once apply has made them (a deployment with them runs its rounds here)
        self.dbz = p.settings.route == "debezium_zerobus"
        self.ct = p.settings.capture == "ct"   # the staging wait reads change versions; other captures wait on digests
        self.applied = True   # from here a teardown removes what apply recorded, even after a failure
        t0 = self.clock()
        try:
            deploy.apply(self.config, self.w, self.session, yes=True, out=self.out, hot_wait_s=self.snapshot_wait_s,
                        timings=self.timings, profile=self.profile)
        finally:   # the parts apply got through: marks, a failed apply's too
            at = t0
            for name, keys in APPLY_MARKS:
                if any(k not in self.timings for k in keys):
                    break
                at += sum(float(self.timings[k]) for k in keys)
                self.mark(name, at)
        self.mark("applied")
        rows = deploy.mine(self.session, c)
        dep = next((r["detail"] for r in rows if r["kind"] == "deploy"), None)
        if not dep or dep.get("complete") is False:
            raise RuntimeError("ConnCheck: apply recorded no complete deployment")
        self.d = dep["deploy"]
        if "jobs" in self.d:   # what apply recorded for this deployment (land and silver when it has jobs)
            self.jobs = list(self.d["jobs"])
        self.mixed = fr.is_mixed(self.d)

    def hold_producer(self, name: str, on: bool) -> str:
        """Stops (on) or starts (off) one debezium_zerobus landing's Debezium Server: deploy.hold_landing(w, session,
        config, name, hold=on, profile=profile), which returns what it found ("not running" / "not started" on a stop,
        "started" / "running" on a start). [x]"""
        from . import deploy
        return deploy.hold_landing(self.w, self.session, self.config, name, hold=on, profile=self.profile)

    def waiting_tenants(self, want: dict) -> set:
        """The tenants of the landings the last silver round skipped (its "waiting": a landing waiting for its
        snapshot). Not expected to match that round: the round's pass criteria are the other landings' tenants."""
        return {t for t in {k[0] for k in want} if fr.landing_of(self.d, t)["name"] in self.waiting}

    def connection_of(self, tenant: str) -> str:
        return next(r["connection"] for r in fr.tenants_of(self.d) if r["tenant"] == tenant)

    def by_source(self) -> dict:
        """{(connection, database): [tenants]} of the deployment's tenants: each read through its connection and database."""
        out = {}
        for r in fr.tenants_of(self.d):
            out.setdefault((r["connection"], r.get("database") or self.d["database"]), []).append(r["tenant"])
        return out

    def by_connection(self) -> dict:
        """{connection: [tenants]} of the deployment's tenants."""
        out = {}
        for (conn, _), tenants in self.by_source().items():
            out.setdefault(conn, []).extend(tenants)
        return out

    def database_of(self, tenant: str) -> str:
        """The source database a tenant's reads and writes go to: its landing's (the record's for one landing)."""
        return next((r["database"] for r in fr.tenants_of(self.d) if r["tenant"] == tenant), self.d["database"])

    def engine_of_tenant(self, tenant: str) -> str:
        """The checksum engine a tenant's source is rendered by: its landing's source type, else the record's (SQL Server
        only so far: another type is refused by name)."""
        src = fr.landing_of(self.d, tenant).get("source_type") or self.d.get("source_type") or "sqlserver"
        if src not in SOURCE_ENGINES:
            raise ValueError(f"source {src}: the check reads and writes SQL Server only so far")
        return SOURCE_ENGINES[src]

    def remote(self, conn: str, q: str, database: str | None = None) -> list:
        """q on the source through the UC connection conn (remote_query, its arguments bound), in the database given
        (the record's when none)."""
        return [tuple(r) for r in self.session.sql("SELECT * FROM remote_query(:conn, database => :db, query => :q)",
                                                   {"conn": conn, "db": database or self.d["database"], "q": q}).collect()]

    def read_layout(self) -> None:
        """Each (tenant, table)'s columns, key and identity (columns_sql through its connection), and its id range's
        base (its largest key + ID_GAP). [x]"""
        flows = sorted(self.d["tables"])
        absent = {tuple(k) for k in self.d.get("absent") or []}
        tenant_of = {r["tenant"].lower(): r["tenant"] for r in fr.tenants_of(self.d)}   # the config's spelling, always:
        table_of = {x.lower(): x for x in flows}                                     # the silver tables are named so
        fix = lambda k: (tenant_of.get(k[0].lower(), k[0]), table_of.get(k[1].lower(), k[1]))   # noqa: E731
        for (conn, db), tenants in self.by_source().items():
            got = layout(self.remote(conn, columns_sql(tenants, flows), db))
            self.tables.update({fix(k): v for k, v in got.items() if fix(k) not in absent})
        keyed = sorted(k for k, x in self.tables.items() if x["key"])
        for (conn, db), tenants in self.by_source().items():
            mine = [k for k in keyed if k[0] in tenants]
            for i in range(0, len(mine), CHUNK):
                q = " UNION ALL ".join(f"SELECT N'{t}' AS s, N'{x}' AS t, ISNULL(MAX(CAST({_q(self.tables[(t, x)]['key'])} "
                                       f"AS bigint)), 0) AS m FROM {_q(t)}.{_q(x)}" for t, x in mine[i:i + CHUNK])
                for s, t, m in self.remote(conn, q, db):
                    self.base[fix((s, t))] = int(m) + ID_GAP

    # -- the deployment's rounds (merge and hybrid: the jobs' work, run here as the driver runs it)
    def staged_tenants(self) -> list:
        """The tenants whose writes a gateway stages: every tenant, one landing; else the staged landings' tenants."""
        if not self.mixed:
            return [r["tenant"] for r in fr.tenants_of(self.d)]
        return [t for L in fr.landings_of(self.d) if L["route"] in STAGED_ROUTES for t in fr.tenant_names(L)]

    def land_views(self) -> list:
        """The deployment as each staged landing's round sees it (rounds.landing_view), the held landing left out. One
        landing: the record itself."""
        if not self.mixed:
            return [self.d]
        return [fr.landing_view(self.d, L["name"]) for L in fr.landings_of(self.d)
                if L["route"] in STAGED_ROUTES and L["name"] != self.held_landing]

    def land(self, mark: str | None = None) -> int:
        """Each gateway's change files into the change log (rounds.land), each staged landing's when mixed: the rows
        added."""
        got = {}
        for d in self.land_views():
            got.update(job.run(self.w, self.session, d, "land").get("land") or {})
        if mark:
            self.mark(mark)
        return sum(int(v.get("rows") or 0) for v in got.values())

    def snapshot_all(self) -> None:
        """Land and copy the staged snapshots, round after round, until every (tenant, table) of the staged tenants is
        copied: the snapshot_landed mark. Refused after snapshot_wait_s. [x]"""
        want = set(fr.pairs(self.d, self.staged_tenants()))
        t0 = self.clock()
        while True:
            self.land()
            for d in self.land_views():
                job.run(self.w, self.session, d, "snapshots")
            missing = sorted(want - set(fr.done(self.session, self.d)))
            if not missing:
                break
            if self.clock() - t0 > self.snapshot_wait_s:
                raise RuntimeError(f"snapshots not copied after {self.snapshot_wait_s:.0f} s: "
                                   f"{', '.join(f'{t}.{x}' for t, x in missing[:5])}")
            self.sleep(self.every_s)
        self.mark("snapshot_landed")

    def silver(self, mark: str | None, n: int | None = None) -> dict:
        """One silver round over the deployment's tables (rounds.silver: snapshots first); the mark when it ends (its
        first time only; None: no mark). n: the change round it belongs to (None: a catch-up pass in wait()). Returns
        the pass's record: its round, mark, seconds, moves and, for a mixed run, each landing's started, ended and
        seconds (landings), the idle and waiting landings."""
        # a mixed run runs this in a background thread (start): it touches only its own keys (marks, appends, the waiting
        # set's assignment), and the polls read them only between passes' reads (waiting_tenants) or after the join
        got = job.run(self.w, self.session, self.d, "silver")
        if got.get("missing"):
            raise RuntimeError(f"silver round: {got.get('why')} (first: {got.get('first_missing')})")
        self.waiting = set(got.get("waiting") or [])   # job.silver_landings' waiting landings (none for one landing)
        res = (got.get("silver") or {}) if self.mixed else got   # a mixed round's result is apply_landings' under silver
        if mark:
            self.mark(mark)
        if self.mixed:
            self.applied_to.update(got.get("to") or {})
        timing = {k: {"started": v["started"], "ended": v["ended"], "seconds": v["seconds"], "round_s": v["seconds"],
                      **{s: v[s] for s in job.LANDING_STEPS if s in v}}
                  for k, v in (res.get("landings") or {}).items() if "started" in v} if self.mixed else {}
        if timing:
            self.runs.append(timing)
        rec = {"round": n, "mark": mark, "silver_s": res.get("silver_s"), "moves": res.get("moves"), "landings": timing}
        if self.mixed:
            rec.update(idle=sorted(got.get("idle") or []), waiting=sorted(self.waiting))
            if res.get("steps"):   # the pass's setup: its once-only steps and every landing's setup steps (ran or not)
                rec["setup"] = {**res["steps"], "landings": res.get("setup_steps") or {}}
        self.pumps.append(rec)
        return rec

    def cdc_gateways(self) -> list:
        """The staged landings whose capture is not change tracking (their staged changes reach the log only by a land)."""
        return [L for L in fr.landings_of(self.d) if L["route"] in STAGED_ROUTES and L.get("capture") != "ct"]

    def pending_passes(self) -> bool:
        """Whether a silver round now would apply something: a CDC gateway's staged changes (no cheap read says: always),
        else job.pending_landings' new Debezium landings (their log's newest positions are past the ones the last silver
        round read: a delivery that lagged). False with no jobs. [x]"""
        if not self.jobs:
            return False
        if self.cdc_gateways():
            return True
        return bool(job.run(self.w, self.session, self.d, "pending", applied=dict(self.applied_to)).get("new"))

    def start(self, fn, *args):
        """spawn(fn, *args), kept in background until settle(): its future is returned for its result."""
        fut = self.spawn(fn, *args)
        self.background.append(fut)
        return fut

    def join(self, fut):
        """fut's result, joined: it leaves the background (settle has nothing to do for it)."""
        self.background = [f for f in self.background if f is not fut]
        return fut.result()

    def settle(self) -> None:
        """Waits for every background silver round started so far (the run's end: the teardown must not race one). A
        round that failed and was never joined is the run's error (unless one is already)."""
        futures.wait(self.background)
        for fut in self.background:
            e = fut.exception()
            if e is not None and self.error is None:
                self.error = f"{type(e).__name__}: {e}"
        self.background = []

    def extra_pass(self, n: int) -> dict:
        """An extra silver pass of round n (a mixed run's catch-up, run in the background): a CDC gateway's land first
        (its staged changes), then the silver pass, unmarked."""
        if self.cdc_gateways():
            self.land()
        return self.silver(None, None)   # round None: a catch-up pass (as pass_'s were), not a change round's

    # -- digests
    def source_digests(self) -> dict:
        """{(tenant, table): (rows, digest)} on the source, through each tenant's connection and database, rendered by
        its source type's engine. [x]"""
        out = {}
        for (conn, db), tenants in self.by_source().items():
            items = [(f"{t}|{x}", self.tables[(t, x)]["columns"], f"{_q(t)}.{_q(x)}")
                     for t, x in sorted(k for k in self.tables if k[0] in tenants and self.tables[k]["columns"])]
            rows, _ = digest_rows(self.engine_of_tenant(tenants[0]), items, lambda q, conn=conn, db=db: self.remote(conn, q, db))
            for g, n, dg in rows:
                t, _, x = str(g).partition("|")
                out[(t, x)] = (int(n), int(dg or 0))
        return out

    def silver_digests(self, tenants: set | None = None) -> tuple:
        """({(tenant, table): (rows, digest)}, [tables not made yet]) in the deployment's silver: the silver schema's
        table is the union view a reader sees (every landing's rows). By _source, each tenant's own rows: one batch of
        digests like source_digests (digest_rows). A table whose tenants' checksum columns differ (their sources do)
        is read per group of tenants, each filtered to the group's _source. tenants: only these tenants (one landing's
        read of a mixed run), always filtered by _source. [x]"""
        cat, sch = hot._q(self.d["catalog"]), hot._q(self.d["silver"])
        label = {r["tenant"]: r["label"] for r in fr.tenants_of(self.d)}
        items = []
        for x in sorted({t for _, t in self.tables}):
            groups: dict = {}
            for t in sorted(t for t, xx in self.tables if xx == x and (tenants is None or t in tenants)):
                cols = self.tables[(t, x)]["columns"]
                groups.setdefault(json.dumps(cols, sort_keys=True), (cols, []))[1].append(label.get(t, fr.member(self.d, t)))
            rel = f"{cat}.{sch}.{hot._q(x)}"
            for cols, labels in groups.values():
                whole = len(groups) == 1 and tenants is None   # one group of every tenant: the union view as it is
                items.append((x, cols, rel, "" if whole else source_in(labels)))
        rows, missing = digest_rows("databricks", items, lambda q: self.session.sql(q).collect())
        by_label = {v: k for k, v in label.items()}
        got = {}
        for g, n, dg in rows:
            x, _, member = str(g).partition("|")
            got[(by_label.get(member, member.split(".", 1)[-1]), x)] = (int(n), int(dg or 0))
        return got, missing

    def history_schemas(self) -> dict:
        """{tenant: the silver schema its history is in} when the deployment keeps history (the record's history, SCD type 2);
        {} otherwise. A mixed run's landings each have their own silver schema (<silver>__<landing>, applier.landing_d)."""
        from .applier import LANDING_SEP
        if not (self.d or {}).get("history"):
            return {}
        return {r["tenant"]: self.d["silver"] + (LANDING_SEP + fr.landing_of(self.d, r["tenant"])["name"] if self.mixed else "")
                for r in fr.tenants_of(self.d)}

    def history_digests(self, schemas: dict) -> tuple:
        """({(tenant, table): (rows, digest)}, [tables not made yet]) of each history's open versions (__END_AT IS NULL) in
        its tenant's silver schema: silver_digests' digest of <table>__history. [x]"""
        from lfc_log_silver.silver import SUFFIX
        cat = hot._q(self.d["catalog"])
        label = {r["tenant"]: r["label"] for r in fr.tenants_of(self.d)}
        items = []
        for x in sorted({t for _, t in self.tables}):
            groups: dict = {}
            for t in sorted(t for t, xx in self.tables if xx == x):
                cols = self.tables[(t, x)]["columns"]
                groups.setdefault((schemas[t], json.dumps(cols, sort_keys=True)), (cols, []))[1].append(
                    label.get(t, fr.member(self.d, t)))
            for (schema, _), (cols, labels) in groups.items():
                rel = f"{cat}.{hot._q(schema)}.{hot._q(x + SUFFIX)}"
                items.append((x, cols, rel, f"__END_AT IS NULL AND {source_in(labels)}"))
        rows, missing = digest_rows("databricks", items, lambda q: self.session.sql(q).collect())
        by_label = {v: k for k, v in label.items()}
        got = {}
        for g, n, dg in rows:
            x, _, member = str(g).partition("|")
            got[(by_label.get(member, member.split(".", 1)[-1]), x)] = (int(n), int(dg or 0))
        return got, missing

    def history_counts(self, schemas: dict) -> tuple:
        """({(tenant, table, key): (open, closed)} of the check's keys in its id range, [(tenant, table, key) with more than
        one open version], [tables not made yet]): one statement a chunk per read (union_rows), each tenant's own rows
        (_source) and its id range (base to base + rounds' rows). [x]"""
        from lfc_log_silver.silver import SUFFIX
        cat = hot._q(self.d["catalog"])
        label = {r["tenant"]: r["label"] for r in fr.tenants_of(self.d)}
        ranged, whole = [], []
        for (t, x), info in sorted(self.tables.items()):
            if not info["key"] or (t, x) not in self.base:
                continue
            k, rel = hot._q(info["key"]), f"{cat}.{hot._q(schemas[t])}.{hot._q(x + SUFFIX)}"
            who = source_in([label.get(t, fr.member(self.d, t))])
            lo, hi = self.base[(t, x)], self.base[(t, x)] + self.rounds * CHANGE_ROWS
            ranged.append((x, f"SELECT concat('{x}|', _source) AS g, {k} AS k, "
                              f"sum(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END) AS o, "
                              f"sum(CASE WHEN __END_AT IS NOT NULL THEN 1 ELSE 0 END) AS c FROM {rel} "
                              f"WHERE {who} AND {k} > {lo} AND {k} <= {hi} GROUP BY _source, {k}"))
            whole.append((x, f"SELECT concat('{x}|', _source) AS g, k FROM (SELECT _source, {k} AS k, "
                             f"sum(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END) AS o FROM {rel} WHERE {who} "
                             f"GROUP BY _source, {k}) WHERE o > 1"))
        run = lambda q: self.session.sql(q).collect()   # noqa: E731
        by_label = {v: k for k, v in label.items()}

        def key_of(g, k) -> tuple:   # a row's label (table|member) as (tenant, table, key)
            x, _, member = str(g).partition("|")
            return by_label.get(member, member.split(".", 1)[-1]), x, int(k)
        rows, missing = union_rows(ranged, lambda part: " UNION ALL ".join(p[1] for p in part), run, "databricks")
        counts = {key_of(g, k): (int(o), int(c)) for g, k, o, c in rows}
        bad, _ = union_rows(whole, lambda part: " UNION ALL ".join(p[1] for p in part), run, "databricks")
        return counts, [key_of(g, k) for g, k in bad], missing

    def history_round(self, r: int) -> None:
        """The history's claim after round r caught up (a deployment that keeps history; nothing else): (a) each (tenant,
        table)'s open versions are silver's rows (count and digest), (b) each key the rounds since the last claim updated or
        deleted gained one closed version per change (history_note), (c) no key has two open versions. A failure raises
        (the run stops, as a round not caught up does). [x]"""
        schemas = self.history_schemas()
        if not schemas:
            return
        self.settle()   # a mixed run's background silver pass writes the history in the same statements: it ends first
        open_got, missing_d = self.history_digests(schemas)
        silver, missing_s = self.silver_digests()
        counts, two, missing_c = self.history_counts(schemas)
        problems = history_problems(self.hist_expect, self.hist_counts, counts, open_got, silver,
                                    sorted(set(missing_d) | set(missing_c) | set(missing_s)), two)
        self.hist_rows.append({"round": r, "keys": len(self.hist_expect), "tables": len(silver), "problems": problems[:10],
                               "problems_count": len(problems)})
        if problems:
            raise RuntimeError(f"round {r}: the history: " + "; ".join(problems[:5]))
        self.hist_counts, self.hist_expect = counts, {}

    def history_summary(self) -> dict:
        """The history claims of a run that keeps history (result()["history"]): ok when every claim ran and none failed."""
        return {"ok": bool(self.hist_rows) and not any(r["problems_count"] for r in self.hist_rows),
                "rounds": [r["round"] for r in self.hist_rows], "keys_expected": sum(r["keys"] for r in self.hist_rows),
                "problems": [p for r in self.hist_rows for p in r["problems"]][:10]}

    def history_note(self, r: int, failed: set) -> None:
        """Round r's changes, for the next history claim: the closed versions each touched key gains (history_touched)."""
        for k, n in history_touched(self.tables, self.base, r, failed).items():
            self.hist_expect[k] = self.hist_expect.get(k, 0) + n

    def leaks(self) -> list:
        """[(tenant, landing, table, rows)]: a tenant's rows in a landing's table it doesn't land through (the own
        landing only; a mixed run's). One statement per landing over the tables; none for one landing. wait() reads it
        once a round, after the catch-up (its polls don't). [x]"""
        if not self.mixed:
            return []
        self.leak_checks += 1
        label = {r["tenant"]: r["label"] for r in fr.tenants_of(self.d)}
        by_label = {v: k for k, v in label.items()}
        items = []
        for L in fr.landings_of(self.d):
            others = sorted(label[t] for t in label if t not in fr.tenant_names(L))
            if not others:
                continue
            schema = ".".join(hot._q(part) for part in L["silver"].split("."))
            items += [(f"{x}|{L['name']}", f"{schema}.{hot._q(x)}", source_in(others))
                      for x in sorted({t for _, t in self.tables})]
        rows, _ = union_rows(items, leak_union, lambda q: self.session.sql(q).collect(), "databricks")
        out = []
        for g, n in rows:
            x, name, member = str(g).split("|", 2)
            if int(n):
                out.append((by_label.get(member, member.split(".", 1)[-1]), name, x, int(n)))
        return out

    def pass_(self, mark: str) -> None:
        """One landing pass between two polls: Debezium's route runs its silver round alone (Debezium lands on its own);
        a gateway's land, then its silver round. A mixed run lands each staged landing, then one silver round. A
        catch-up pass counts in the check stage (its round is None in pumps)."""
        if self.mixed:
            self.land()
            self.silver(mark)
        elif self.dbz:
            self.silver(mark)
        elif self.jobs:
            self.land()
            self.silver(mark)

    def landings_in_order(self) -> list:
        """The deployment's landings, the faster one first (flowthrough_test.faster, else the config's own)."""
        faster = self.test.get("faster") or fr.landings_of(self.d)[0]["name"]
        return sorted(fr.landings_of(self.d), key=lambda L: L["name"] != faster)

    def read_order(self) -> list:
        """The landings in the order this poll reads them: the faster first on even polls, the slower first on odd ones
        (each poll alternates, so neither landing is always read first: a stamp is the read's clock, not an order)."""
        order = self.landings_in_order()
        if self.poll_no % 2:
            order = order[::-1]
        self.poll_no += 1
        return order

    def take_runs(self) -> list:
        """The silver passes recorded since the last call (a round's passes: its change pass and its catch-up passes)."""
        runs, self.runs = self.runs, []
        return runs

    def poll(self, only: set | None, skip: set) -> tuple:
        """One poll: ({(tenant, table): (rows, digest)}, [tables not made yet], {tenant: the clock at the read that showed it}).
        One landing: one read of every tenant, as before (the stamps empty). A mixed run reads each landing's tenants on
        their own, in read_order, and stamps each read with the clock after it: a tenant's catch-up is then its landing's
        read, not the poll's (the latency numbers). A waiting landing (skip) is not read."""
        if not self.mixed:
            got, missing = self.silver_digests()
            return got, missing, {}
        got, missing, at = {}, [], {}
        for L in self.read_order():
            ts = {t for t in fr.tenant_names(L) if t not in skip and (only is None or t in only)}
            if not ts:
                continue
            g, miss = self.silver_digests(ts)
            got.update(g)
            missing += [m for m in miss if m not in missing]
            now = self.clock()
            at.update({t: now for t in ts})
        return got, missing, at

    def differs(self, want: dict, got: dict, missing: list, skip: set, only: set | None) -> tuple:
        """(keys, bad, diff) of one poll against the expected digests: the (tenant, table) keys compared (not skipped,
        the only set), the tenants with a pair differing or missing, and the differing pairs as text ([] when caught up)."""
        keys = set(want) | set(got)
        if only is not None:
            keys = {k for k in keys if k[0] in only}
        keys = {k for k in keys if k[0] not in skip}
        bad = {k[0] for k in keys if got.get(k) != want.get(k)} | {t for t, x in want if x in missing and t not in skip}
        diff = sorted([f"{t}.{x}" for k in keys if got.get(k) != want.get(k) for t, x in [k]]
                      + [f"{x} (not made)" for x in missing])
        return keys, bad, diff

    def wait(self, n: int, written: float, want: dict, wait_s: float, silver_mark: str = "silver2",
             catch_up: bool = False, only: set | None = None, pending=None, done: list | tuple = ()) -> dict:
        """Round n's row: silver polled until it equals want (no pair missing, differing or extra) or wait_s. catch_up:
        a pass (pass_) between the polls, for a round whose changes don't reach silver by themselves (the snapshot,
        Debezium's route); a gateway's change round lands and runs silver once, before its wait, and only polls. only:
        the tenants the row is about (a held round's other landings). A mixed run's row also says each tenant: caught_up,
        caught_at (the clock at the read of its landing that first matched: poll), latency_s (from the writes),
        landing_latency_s (its landing's end of the pass that made it match, from the writes), and the leaks read once,
        after the catch-up (wait_mixed). pending: the round's silver pass already running (a mixed run's change pass);
        done: the round's silver passes already run (a mixed run's snapshot pass)."""
        if self.mixed:
            return self.wait_mixed(n, written, want, wait_s, only, pending, done, silver_mark)
        t0, polls = self.clock(), 0
        only_t = None if only is None else set(only)
        while True:
            skip = self.waiting_tenants(want)
            got, missing, at = self.poll(only_t, skip)
            polls += 1
            keys, bad, diff = self.differs(want, got, missing, skip, only)
            if not diff or self.clock() - t0 > wait_s:
                break
            self.sleep(self.every_s)
            if catch_up:
                self.pass_(silver_mark)
        self.last_runs = self.take_runs()   # the silver passes of this round (none for one landing)
        now = self.clock()
        row = {"round": n, "caught_up": not diff, "latency_s": round(now - written, 1), "wait_s": round(now - t0, 1),
               "pairs": len(want), "differs": diff[:10]}
        if self.waiting:
            row["waiting"] = sorted(self.waiting)
        return {**row, "bound": "upper"} if not diff and polls == 1 else row

    def wait_mixed(self, n: int, written: float, want: dict, wait_s: float, only: set | None, pending, done,
                   silver_mark: str = "silver2") -> dict:
        """wait() for a mixed run. The round's silver pass (pending: the change pass, started before the wait) runs in the
        background while the tenants are polled: each tenant is stamped at the read of its landing where its pairs first
        match, during the pass or after it (caught_at), so its latency is its own landing's, not the pass's end. When
        the pass ends and a tenant still differs, the landings are checked (pending_passes): something new (a lagging
        Debezium delivery, a CDC gateway) gets another pass in the background, EXTRA_PASSES at most; otherwise the polls
        only read. Each tenant's landing_latency_s is its landing's ended in the pass it matched in (the pass's result).
        The row's passes and landings (round_landings) say what ran; the pass's marks (silver_end_<landing>_r<n>) are
        kept. The leaks are read once, after the last pass."""
        t0, polls = self.clock(), 0
        only_t = None if only is None else set(only)
        recs = list(done)            # this round's silver passes' records, in order
        inflight = pending           # the pass running now (its record joins recs when it ends)
        first: dict = {}             # tenant -> the clock at the read that first matched
        pass_of: dict = {}           # tenant -> the index in recs of the pass running or last ended at that read
        extra = 0
        try:
            while True:
                if inflight is not None and inflight.done():
                    recs.append(self.join(inflight))
                    inflight = None
                at_pass = len(recs) if inflight is not None else len(recs) - 1
                skip = self.waiting_tenants(want)
                got, missing, at = self.poll(only_t, skip)
                polls += 1
                keys, bad, diff = self.differs(want, got, missing, skip, only)
                for t in {k[0] for k in keys}:
                    if t in bad:   # a tenant that differs now is not matched: its stamp starts again at its next match
                        first.pop(t, None)
                        pass_of.pop(t, None)
                    elif t in at:
                        first.setdefault(t, at[t])
                        pass_of.setdefault(t, at_pass)
                if not diff and inflight is not None:   # caught up with its pass still running: join it, then poll again
                    recs.append(self.join(inflight))    # (the waiting set it leaves is read by that poll)
                    inflight = None
                    continue
                if not diff or self.clock() - t0 > wait_s:
                    break
                # a CDC gateway: no cheap read, so no cap (wait_s binds); the snapshot round (silver1): its budget is snapshot_wait_s
                limit = None if self.cdc_gateways() or silver_mark == "silver1" else EXTRA_PASSES
                if inflight is None and (limit is None or extra < limit) and self.pending_passes():
                    inflight = self.start(self.extra_pass, n)
                    extra += 1
                self.sleep(self.every_s)
        except BaseException:   # the round's own failure: the pass running is let end before the error goes on
            if inflight is not None:
                futures.wait([inflight])
            raise
        if inflight is not None:
            recs.append(self.join(inflight))   # a pass that failed raises here, as the change pass did in silver()
        self.last_runs = self.take_runs()
        leaks = self.leaks()   # the tenants' rows in other landings' tables, once a round (after the last pass)
        diff += [f"{t}.{x} in {name} (not its landing)" for t, name, x, _ in leaks]
        bad |= {lk[0] for lk in leaks}
        now = self.clock()
        tenants = sorted({k[0] for k in keys})
        caught = not diff
        done_at = max((first[t] for t in tenants if t in first), default=now) if caught else now
        row = {"round": n, "caught_up": caught, "latency_s": round(done_at - written, 1), "wait_s": round(now - t0, 1),
               "pairs": len(want), "differs": diff[:10], "passes": len(recs), "landings": self.round_landings(recs)}
        setup = next((r["setup"] for r in reversed(recs) if r.get("setup")), None)   # the same last pass as the landings' steps
        if setup:
            row["setup"] = setup
        if self.waiting:
            row["waiting"] = sorted(self.waiting)
        self.leaked += [{"round": n, "tenant": t, "landing": name, "table": x, "rows": c} for t, name, x, c in leaks]
        row["tenants"] = {}
        for t in tenants:
            ok = t not in bad
            L = fr.landing_of(self.d, t)["name"]
            ended = self.landing_end(recs, pass_of.get(t, -1), L) if ok and t in first else None
            row["tenants"][t] = {"caught_up": ok, "caught_at": first.get(t) if ok else None,
                                 "latency_s": round(first[t] - written, 1) if ok and t in first else None,
                                 "landing_latency_s": round(ended - written, 1) if ended is not None else None}
        for L in self.round_landings(recs):
            if L["ended"] is not None:
                self.mark(f"silver_end_{L['name']}_r{n}", L["ended"])
        return {**row, "bound": "upper"} if caught and polls == 1 else row

    @staticmethod
    def landing_end(recs: list, index: int, name: str):
        """The ended of landing `name` in the last pass up to recs[index] that ran it (None: none did)."""
        for r in reversed(recs[:index + 1]):
            if name in (r.get("landings") or {}):
                return r["landings"][name]["ended"]
        return None

    def round_landings(self, recs: list) -> list:
        """Each landing of the deployment's timing in a round: the last pass of the round that named it (ran: started,
        ended, seconds; idle or waiting: their flags, no times), one entry per landing in the record's order."""
        out = {L["name"]: {"name": L["name"], "started": None, "ended": None, "seconds": None, "idle": False,
                           "waiting": False} for L in fr.landings_of(self.d)}
        for r in recs:   # a mention that ran sets the timing; idle or waiting sets the flag and keeps the last run's timing
            for name, x in (r.get("landings") or {}).items():
                if name in out:
                    out[name].update(started=x["started"], ended=x["ended"], seconds=x["seconds"], idle=False, waiting=False,
                                     **{k: x[k] for k in ("round_s", *job.LANDING_STEPS) if k in x})
            for name in r.get("idle") or []:
                if name in out:
                    out[name].update(idle=True, waiting=False)
            for name in r.get("waiting") or []:
                if name in out:
                    out[name].update(idle=False, waiting=True)
        last = next((r["setup"] for r in reversed(recs) if r.get("setup")), None)   # the steps of the round's last pass
        for name, st in ((last or {}).get("landings") or {}).items():   # every landing's, ran, idle or waiting
            if name in out:
                out[name].update({k: st[k] for k in job.LANDING_STEPS if k in st})
        return list(out.values())

    def wait_held(self, n: int, written: float, want: dict, name: str, catch_up: bool, moved: set, pending=None) -> dict:
        """A held round (flowthrough_test.hold): the other landings' tenants are waited for (wait); the held landing's
        tenants whose source moved this round must not match it (its producer is stopped): one silver read after the
        wait. The row's caught_up: the others caught up and no held tenant did; its hold says which."""
        tenants = [r["tenant"] for r in fr.tenants_of(self.d)]
        held = sorted(t for t in tenants if fr.landing_of(self.d, t)["name"] == name)
        row = self.wait(n, written, want, self.wait_s, catch_up=catch_up, only=set(tenants) - set(held), pending=pending)
        got, _ = self.silver_digests()
        held_moved = [t for t in held if t in moved]
        matched = [t for t in held_moved if all(got.get(k) == want.get(k) for k in want if k[0] == t)]
        row["hold"] = {"landing": name, "held_tenants": held, "held_moved": held_moved, "held_caught_up": matched}
        row["caught_up"] = row["caught_up"] and not matched
        return row

    def not_held_back(self, runs: list) -> list:
        """The overlap claim (mixed), one entry per silver pass in which both landings ran: [{faster, slower, ok, tie,
        faster_started_s, faster_ended_s, slower_started_s, slower_ended_s}], the times from the pass's first start.
        faster: flowthrough_test.faster, else the config's own landing. ok: the faster landing's round started before
        the slower one ended and ended before it ended: a serial pass (the faster started after the slower finished)
        fails, and so does a faster round that waited for the slower's end. tie: the faster's end or start equals the
        slower's end (ok is False: the order isn't shown). No pass with both landings: one entry, ok None (the claim
        needs both landings). The times are the passes' (applier's per-landing started and ended, job side)."""
        names = [L["name"] for L in fr.landings_of(self.d)]
        faster = self.test.get("faster") or names[0]
        out = []
        for run in runs:
            f = run.get(faster)
            for slow in (x for x in names if x != faster):
                s = run.get(slow)
                if not f or not s:
                    continue
                base = min(f["started"], s["started"])
                out.append({"faster": faster, "slower": slow,
                            "ok": f["started"] < s["ended"] and f["ended"] < s["ended"],
                            "tie": f["ended"] == s["ended"] or f["started"] == s["ended"],
                            "faster_started_s": round(f["started"] - base, 3), "faster_ended_s": round(f["ended"] - base, 3),
                            "slower_started_s": round(s["started"] - base, 3), "slower_ended_s": round(s["ended"] - base, 3)})
        if out:
            return out
        return [{"faster": faster, "slower": next((x for x in names if x != faster), None), "ok": None, "tie": False}]

    def versioned(self, tenant: str | None = None) -> bool:
        """The writes read the source's change-tracking version and the staging wait uses it: a gateway route whose
        capture is change tracking (Debezium's route and CDC captures wait on their own)."""
        dbz, ct = self.flags(tenant)
        return ct and not dbz

    def flags(self, tenant: str | None = None) -> tuple:
        """(debezium, change tracking) of a tenant's landing: the record's route and capture when the deployment is
        mixed, else the plan's (self.dbz, self.ct)."""
        if not self.mixed or tenant is None:
            return self.dbz, self.ct
        L = fr.landing_of(self.d, tenant)
        return L["route"] == "debezium_zerobus", L.get("capture") == "ct"

    def any_versioned(self) -> bool:
        """Some tenant's writes read a change-tracking version (one landing: the deployment's)."""
        if not self.mixed:
            return self.versioned()
        return any(self.versioned(r["tenant"]) for r in fr.tenants_of(self.d))

    # -- staging (B9): a change round lands once its writes are staged
    def staged_version(self, g: dict):
        """The newest change version the gateway g has staged (gateway_staging.change_version), None while none. [x]"""
        from lfc_change_source import gateway_staging as gs
        return gs.change_version(self.session, fr._root(self.w, g["id"]))

    def staged_gateways(self) -> list:
        """The gateways a round waits for: every gateway (one landing); else the staged landings' (not the held one's)."""
        if not self.mixed:
            return self.d["gateways"]
        names = {g for L in fr.landings_of(self.d) if L["route"] in STAGED_ROUTES and L["name"] != self.held_landing
                 for g in L.get("gateways") or []}
        return [g for g in self.d["gateways"] if g["name"] in names]

    def gateway_versions(self) -> dict:
        """{gateway: the change version its tenants' writes of the last round reached} (the gateways with a write)."""
        out = {}
        for g in self.staged_gateways():
            seen = [self.versions[t] for t in g["tenants"] if t in self.versions]
            if seen:
                out[g["name"]] = max(seen)
        return out

    def wait_staged(self, n: int) -> None:
        """Round n waits until every gateway the writes reached has staged a change file whose cursor covers the
        version its writes read (a gateway's cursor is the change version). Polled every every_s, refused after wait_s."""
        want = self.gateway_versions()
        t0 = self.clock()
        while True:
            short = {}
            for g in self.staged_gateways():
                if g["name"] in want:
                    have = self.staged_version(g)
                    if have is None or have < want[g["name"]]:
                        short[g["name"]] = (have, want[g["name"]])
            if not short:
                return
            if self.clock() - t0 > self.wait_s:
                raise RuntimeError(f"round {n}: staging not at the writes' change version after {self.wait_s:.0f} s: "
                                   + ", ".join(f"{k} at {h} of {v}" for k, (h, v) in short.items()))
            self.sleep(self.every_s)

    # -- rounds
    def write(self, r: int) -> dict:
        """Round r's changes on the source, one batch a tenant (through its database): what was changed and what
        failed. [x]"""
        made, bad = 0, []
        by = {}
        for (t, x), info in sorted(self.tables.items()):
            s = changes_sql(t, x, info, self.base.get((t, x), 0), r)
            if s and info["key"] and (t, x) in self.base:
                by.setdefault(t, []).append(s)
                made += 1
        self.versions = {}
        for t, stmts in by.items():
            self.written = True
            if self.versioned(t):
                # the tenant's writes, then the source's change-tracking version right after them (the same command)
                tail = [f"PRINT '{VERSION_LINE}' + CAST(CHANGE_TRACKING_CURRENT_VERSION() AS varchar(20));"]
            else:   # Debezium's route, or a capture without change tracking: its version is NULL, nothing to wait on
                tail = []
            text = self.runner("SET NOCOUNT ON; " + "\n".join(stmts + tail), self.database_of(t))
            if self.versioned(t):
                if version_of(text) is None:
                    raise RuntimeError(f"round {r}: no change-tracking version printed after {t}'s writes")
                self.versions[t] = version_of(text)
            bad += failed(text)
        row = {"round": r, "tables": made, "failed": [list(b) for b in bad[:20]], "failed_count": len(bad)}
        self.changes.append(row)
        return row

    def hold_start(self, name: str) -> None:
        """flowthrough_test.hold: the landing's producer stopped before a held round's writes (hold_producer)."""
        self.held_landing = name
        found = self.hold_producer(name, True)
        self.out(f"hold: {name} (debezium_zerobus): its producer {found} before the held round(s); its tenants must "
                 "catch up after the restart")

    def hold_end(self, name: str) -> None:
        """flowthrough_test.hold: the landing's producer started again, before the round after the held ones."""
        found = self.hold_producer(name, False)
        self.held_landing = None
        self.out(f"hold: {name} (debezium_zerobus): its producer {found} after the held round(s)")

    def run(self) -> dict:
        """apply, round 0 (the snapshot in silver), rounds 1..rounds (changes, then silver caught up), teardown (also
        after a failure). A merge or hybrid deployment lands and runs its silver round itself at each step, so the
        stage marks (MARKS) follow the driver's: the first change round's marks are kept. A mixed deployment's rounds
        wait per tenant (result()'s claims). result()."""
        self.mark("start", self.clock())
        try:
            self.deploy()
            self.read_layout()
            if not self.tables:
                raise ValueError("ConnCheck: none of the tables is in the tenants' schemas on the source")
            tenants = [r["tenant"] for r in fr.tenants_of(self.d)]
            have = {(t.lower(), x.lower()) for t, x in self.tables}   # SQL Server names: case-insensitive
            gone = sorted(k for k in fr.pairs(self.d, tenants) if (k[0].lower(), k[1].lower()) not in have)
            if gone:
                raise RuntimeError("the deployment's tables the source doesn't have: "
                                   + ", ".join(f"{t}.{x}" for t, x in gone[:5]))
            t_snap = self.clock()
            done0: list = []   # a mixed run's snapshot pass (its record): the round 0 row's first pass
            if self.dbz and not self.mixed:   # Debezium's own snapshot is in the log: silver is the round
                self.silver("silver1", 0)
            elif self.jobs:   # a mixed run's gateway tenants are snapshotted; its Debezium tenants' are in the log
                self.snapshot_all()
                done0.append(self.silver("silver1", 0))
            want = self.want = self.source_digests()
            left = max(0.0, self.snapshot_wait_s - (self.clock() - t_snap))   # one budget for round 0, not two
            self.rows.append(self.wait(0, self.clock(), want, left, "silver1", catch_up=bool(self.jobs), done=done0))
            if self.rows[-1]["caught_up"]:
                self.mark("check1")
            self.out(f"round 0 (snapshot): {'caught up' if self.rows[-1]['caught_up'] else 'NOT caught up'}")
            if not self.rows[-1]["caught_up"]:
                raise RuntimeError(f"snapshot not in silver after {self.snapshot_wait_s:.0f} s: "
                                   f"{', '.join(self.rows[-1]['differs'])}")
            self.history_round(0)
            hold = self.test.get("hold") if self.mixed else None
            held_rounds = list(range(1, int(hold.get("rounds", 1)) + 1)) if hold else []
            for r in range(1, self.rounds + 1):
                self.current_round = r
                held = bool(hold) and r in held_rounds
                if hold and r == 1:
                    self.hold_start(hold["landing"])
                ch = self.write(r)
                self.history_note(r, {b[0] for b in ch["failed"]})   # the closed versions this round's changes add
                written = self.clock()
                new = self.source_digests()
                self.mark("churned")   # after the writes and their digest read: land_1 is the land alone
                moved_t = {k[0] for k in set(new) | set(want) if new.get(k) != want.get(k)}
                moved = sum(new.get(k) != want.get(k) for k in set(new) | set(want))
                ch["pairs_changed"] = moved
                if not moved:
                    raise RuntimeError(f"round {r}: the source didn't change ({ch['failed_count']} table(s) failed)")
                want = self.want = new
                pending = None   # a mixed run's change pass, running while its tenants are polled (wait_mixed)
                if self.mixed or not self.dbz:
                    if self.any_versioned():   # the writes staged first: one land, then silver (its rows landed, a mixed run's always)
                        self.wait_staged(r)
                    landed = self.land("landed_c1") if self.jobs else 0
                    if self.jobs and self.mixed:
                        pending = self.start(self.silver, "silver2", r)
                    elif self.jobs and landed:
                        self.silver("silver2", r)
                # Debezium's changes reach silver on their own (silver each poll); a capture with no change version
                # to wait on (CDC) polls with the land and silver passes between, as before; a mixed run polls with both
                catch = self.mixed or self.dbz or (not self.ct and bool(self.jobs))
                if held:
                    self.rows.append(self.wait_held(r, written, want, hold["landing"], catch, moved_t, pending=pending))
                else:
                    self.rows.append(self.wait(r, written, want, self.wait_s, catch_up=catch, pending=pending))
                row = self.rows[-1]
                if self.mixed:   # a tenant whose writes didn't move this round has no landing latency (its landing ran for others)
                    for t, v in (row.get("tenants") or {}).items():
                        v["moved"] = t in moved_t
                        if t not in moved_t:
                            v["landing_latency_s"] = None
                if self.mixed and not held:
                    row["not_held_back"] = self.not_held_back(self.last_runs)
                if row["caught_up"]:
                    self.mark("check2")
                    if not held:   # a held round's tenants are behind: their claim is the next caught-up round's
                        self.history_round(r)
                self.out(f"round {r}: {moved} (tenant, table) pair(s) changed; silver "
                         f"{'caught up' if row['caught_up'] else 'NOT caught up'} {row['latency_s']}s after the writes")
                if self.mixed:
                    self.out(breakdown(r, row))
                if held:
                    self.out(f"round {r}: held {hold['landing']}: its tenants "
                             f"{'did not catch up' if not row['hold']['held_caught_up'] else 'CAUGHT UP while stopped'}"
                             f" (moved: {', '.join(row['hold']['held_moved']) or 'none'}); the others "
                             f"{'caught up' if not row['differs'] else 'did NOT'}")
                if hold and r == held_rounds[-1]:
                    self.hold_end(hold["landing"])   # restarted: the next round's catch-up is its check
                if not row["caught_up"]:
                    if held and row["hold"]["held_caught_up"]:
                        raise RuntimeError(f"round {r}: held {hold['landing']}'s tenants caught up while its producer was "
                                           f"stopped: {', '.join(row['hold']['held_caught_up'])}")
                    raise RuntimeError(f"round {r}: silver not caught up after {self.wait_s:.0f} s: "
                                       f"{', '.join(row['differs'])}")
        except Exception as e:
            self.error = f"{type(e).__name__}: {e}"   # the whole reason: the results line and the run log keep it
            self.failed_round = self.current_round
            self.settle()        # a background silver round still running ends first: silver as the failure left it
            self.final_check()   # silver as the failure left it, before the teardown removes it
            raise
        finally:
            self.mark("rounds_end")   # the rounds' end, a failed one's too: the remove stage starts here
            self.settle()             # a background silver round still running ends before the teardown removes its tables
            for line in self.teardown():
                self.out(f"teardown: {line}")
        return self.result()

    def final_check(self) -> None:
        """After a failure, before the teardown: silver read against the last digests the source expected (self.want),
        one row for the failed round (what differs), so the results say which tables were not in silver. A failure
        here is said, not raised: the run's own error stands. Nothing to read (no expected digests yet, or the round's wait
        already has its row): nothing. [x]"""
        if self.want is None or any(r["round"] == self.current_round for r in self.rows):   # a round's own wait said it
            return
        try:
            got, missing = self.silver_digests()
            diff = sorted([f"{t}.{x}" for k in set(self.want) | set(got) if got.get(k) != self.want.get(k) for t, x in [k]]
                          + [f"{x} (not made)" for x in missing])
        except Exception as e:  # noqa: BLE001 -- said; the run's error is the one reported
            self.out(f"final check failed: {type(e).__name__}: {e}")
            return
        self.rows.append({"round": self.current_round, "caught_up": not diff, "final": True, "latency_s": None,
                          "wait_s": 0, "pairs": len(self.want), "differs": diff[:10], "differs_count": len(diff)})
        self.out(f"final check before teardown (round {self.current_round}): {len(diff)} (tenant, table) pair(s) differ")

    def teardown(self) -> list:
        """The deployment stopped (keep) or removed (deploy.remove, delete=True: hot pipelines stopped idle, then
        deleted, gateways, schemas), then the check's rows deleted from the source; each step said, a failure too
        (the next one still runs). Once. [x]"""
        if self.torn:
            return []
        self.torn = True
        from . import deploy
        out = []
        if self.applied:
            try:
                if self.keep:
                    deploy.stop(self.config, self.w, self.session, out=out.append)
                    self.down = True
                else:
                    deploy.remove(self.config, self.w, self.session, delete=True, out=out.append)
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
                if self.keep:   # kept silver has these rows: deleting them here would leave silver a round ahead (B32)
                    out += [f"kept on the source (the kept silver has them; remove with): {s}" for s in stmts]
                    continue
                try:
                    self.runner("SET NOCOUNT ON; " + "\n".join(stmts), self.database_of(t))
                    out.append(f"deleted the check's rows from {len(stmts)} table(s) of {t} on the source")
                except Exception as e:  # noqa: BLE001
                    self.dirty = True
                    out.append(f"source rows of {t} not deleted: {type(e).__name__}: {str(e)[:300]}")
        self.lines += out
        return out

    def times_text(self) -> str:
        """The marks as a times file (stage_check's reading: <mark> <hh:mm:ss> <epoch>), in MARKS order, then the other
        marks (a mixed run's silver_end_<landing>_r<n>) in epoch order."""
        extra = sorted((k for k in self.marks if k not in MARKS and k.startswith("silver_end_")), key=lambda k: self.marks[k])
        return "".join(f"{k} {time.strftime('%H:%M:%S', time.gmtime(self.marks[k]))} {self.marks[k]:.1f}\n"
                       for k in [*[k for k in MARKS if k in self.marks], *extra])

    def claims(self) -> dict:
        """A mixed run's claims, each with what it checked (result()["claims"]): not_held_back (each round all tenants
        caught up, the faster landing's tenants strictly before each other landing's), own_landing_only (no tenant's rows
        in another landing's table, read at each round's end), each_tenant_correct (every round's tenants each caught up,
        the held rounds' held tenants excepted), and hold (flowthrough_test.hold: the held rounds held the held
        landing's tenants while the others caught up, and the round after the restart caught it up)."""
        rows = self.rows
        checked = [c for r in rows for c in r.get("not_held_back", []) if c["ok"] is not None]
        nhb_failed = [{"round": r["round"], **c} for r in rows for c in r.get("not_held_back", []) if c["ok"] is False]
        out = {"not_held_back": {"ok": bool(checked) and not nhb_failed, "checked": len(checked),
                                 "failed": nhb_failed[:10]},
               "own_landing_only": {"ok": self.leak_checks > 0 and not self.leaked, "checks": self.leak_checks,
                                    "leaks": self.leaked[:10]}}
        normal = [r for r in rows if "tenants" in r and "hold" not in r]
        wrong = [{"round": r["round"], "tenants": sorted(t for t, v in r["tenants"].items() if not v["caught_up"])}
                 for r in normal if any(not v["caught_up"] for v in r["tenants"].values())]
        out["each_tenant_correct"] = {"ok": bool(normal) and not wrong, "rounds": len(normal), "wrong": wrong[:10]}
        hold = self.test.get("hold") if self.mixed else None
        if hold:
            held_rows = [r for r in rows if "hold" in r]
            last = max((r["round"] for r in held_rows), default=None)
            after = next((r for r in rows if last is not None and r["round"] == last + 1), None)
            held_ok = bool(held_rows) and all(r["caught_up"] and r["hold"]["held_moved"] for r in held_rows)
            out["hold"] = {"ok": held_ok and bool(after) and after["caught_up"], "landing": hold["landing"],
                           "rounds": [r["round"] for r in held_rows],
                           "held_tenants": held_rows[0]["hold"]["held_tenants"] if held_rows else [],
                           "caught_up_after_restart": bool(after and after["caught_up"])}
        return out

    def result(self) -> dict:
        """The check for a results line: every round's row (round 0 the snapshot, round 1 warm, the rest steady),
        the steady rounds' median latency, ok (every round checked and caught up), the changes, what wasn't compared
        or changed, the teardown, the stage marks, the silver rounds' seconds (merge and hybrid) and, for a mixed
        run, its claims."""
        by = {r["round"]: r for r in self.rows}
        steady = [r["latency_s"] for k, r in by.items() if k >= 2 and r["caught_up"] and "hold" not in r]
        every = all(k in by for k in range(0, self.rounds + 1))
        return {"rounds": self.rows, "build": by.get(0), "warm": by.get(1),
                "measured": {"latency_s": round(statistics.median(steady), 1) if steady else None,
                             "steady_rounds": len(steady)},
                "ok": not self.error and every and all(r["caught_up"] for r in self.rows)
                and (self.down if self.keep else self.gone) and not self.dirty   # a failed stop, remove or cleanup is not clean
                and (not (self.d or {}).get("history") or self.history_summary()["ok"]),
                "changes": self.changes,
                "not_compared": {f"{t}.{x}": v["skipped"] for (t, x), v in sorted(self.tables.items()) if v["skipped"]},
                "not_changed": sorted(f"{t}.{x}" for (t, x), v in self.tables.items() if not v["key"]),
                "teardown": list(self.lines), "marks": dict(self.marks), "pumps": list(self.pumps),
                "jobs": list(self.jobs or []),
                **({"claims": self.claims()} if self.mixed else {}),
                **({"history": self.history_summary()} if (self.d or {}).get("history") else {}),
                **({"error": self.error, "failed_round": self.failed_round} if self.error else {})}


def landing_refusals(p) -> list:
    """Each landing beyond the config's own: the gateway or debezium_zerobus route, and Debezium's settings for a
    debezium_zerobus one (its own flowthrough.debezium.* configuration). The config's own is refusals()'s. [x]"""
    out = []
    for L in p.settings.landings[1:]:
        if L.route not in ("gateway", "debezium_zerobus"):
            out.append(f"landing {L.name}: transport {L.route}: the check runs the gateway and debezium_zerobus routes")
        if L.route == "debezium_zerobus" and not L.debezium:
            out.append(f"landing {L.name}: flowthrough.debezium.* missing: its own configuration needs them (apply starts "
                       "Debezium Server with them)")
    return out


def hold_refusals(p) -> list:
    """Why flowthrough_test.hold or faster can't run: a hold needs two or more landings (one has nothing to hold back),
    the named landing must be one of the config's, and the held rounds leave a round after the restart. [x]"""
    test = p.settings.test or {}
    names = [L.name for L in p.settings.landings]
    out = []
    if test.get("faster") and test["faster"] not in names:
        out.append(f"flowthrough_test.faster {test['faster']!r}: not a landing of this config ({', '.join(names)})")
    h = test.get("hold")
    if not h:
        return out
    route_of = {L.name: L.route for L in p.settings.landings}
    if len(names) < 2:
        out.append("flowthrough_test.hold: tenants on one landing have nothing to hold back (a hold needs two or more landings)")
    elif h.get("landing") not in names:
        out.append(f"flowthrough_test.hold.landing {h.get('landing')!r}: not a landing of this config ({', '.join(names)})")
    elif route_of[h["landing"]] != "debezium_zerobus":
        out.append(f"flowthrough_test.hold.landing {h['landing']!r}: a {route_of[h['landing']]} landing's producer can't be "
                   "stopped (apply refuses it): hold a debezium_zerobus landing")
    k, rounds = int(h.get("rounds", 1)), int(test.get("rounds", 4))
    if k < 1 or k + 1 > rounds:
        out.append(f"flowthrough_test.hold.rounds {k}: 1 or more, with a round after the restart (rounds {rounds})")
    return out


def refusals(p) -> list:
    """Why a config's plan can't run the check: not SQL Server, not the gateway or debezium_zerobus route, no tenant, a
    hot-only plan with fewer than two tenants (n:1), or a debezium_zerobus plan without any flowthrough.debezium.*
    settings (apply starts Debezium Server with them; without them Debezium is yours to run). A plan with jobs (merge,
    hybrid) runs with one tenant or more. Also each landing beyond the config's own (landing_refusals) and the hold and
    faster keys (hold_refusals). [x]"""
    out = []
    if (p.settings.type or "").lower() not in ("", "sqlserver"):
        out.append(f"source {p.settings.type}: the check writes SQL Server only so far")
    if p.settings.route not in ("gateway", "debezium_zerobus", "lfc_bronze"):
        out.append(f"transport {p.settings.route}: the check runs the gateway, debezium_zerobus and lfc_bronze routes")
    if p.settings.route == "debezium_zerobus":
        from . import deploy
        try:
            if deploy.debezium_of(p.settings) is None:   # no flowthrough.debezium.* at all: apply starts no producer
                out.append("flowthrough.debezium.zerobus.client_id: missing: the check runs Debezium Server through "
                           "apply, which starts it from flowthrough.debezium.* (an outside source needs host, port, "
                           "user and password_key there, or the connection's)")
        except ValueError as e:   # flowthrough_config's ConfigError: every missing or wrong key, named
            out.append(str(e).replace("\n", "; "))
    if not p.tenants:
        out.append("no tenants")
    hot_only = bool(p.hot) and not p.jobs
    if hot_only and len(p.tenants) < 2:
        out.append(f"{len(p.tenants)} tenant(s): a hot-only deployment needs two or more (n:1)")
    if not p.jobs and not p.hot:
        out.append("no jobs and no hot pipelines: nothing to test")
    out += landing_refusals(p) + hold_refusals(p)
    return out


def dumps(x) -> str:
    return json.dumps(x, default=str)
