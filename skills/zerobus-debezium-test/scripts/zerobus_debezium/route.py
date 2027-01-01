"""route: what both routes do, wherever Debezium runs (run_in_ws: in the workspace; run_in_vm: on a host of yours):
their flags, the source's login, the names of a producer's objects, each table's key, and the flow once the producer
streams: each table's first change in the log, the snapshot, FlowThrough's CDC layer, the silver rounds (with
--verify, against the snapshot and the log), the dashboard, and the cleanup of what the route made.

    ap = argparse.ArgumentParser(); route.add_args(ap)
    a = ap.parse_args(argv); r = route.Route(a, "dbz")   # r.api, r.wh, r.e, r.how, r.catalog, r.names
    conn, login = r.login()
    ... start a producer for r.names["name"] into r.log ...
    ok = r.rounds(producer)   # then r.report(), and route.cleanup(...) when asked
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract", "lfc-routing", "lfc-log-silver",
            "lfc-source-catalog", "lfc-medallion"):   # a checkout: the sibling skills' packages, when not installed
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))

from lfc_change_source.cdc_log import RESOLVED, SEQUENCES  # noqa: E402
from lfc_change_source.contract import Position  # noqa: E402
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_log_silver import combine, dashboard  # noqa: E402
from lfc_rest import Rest, target_catalog, uc  # noqa: E402
from lfc_routing import rounds, routing  # noqa: E402
from lfc_source_contract import federation  # noqa: E402
from lfc_source_contract.classic_slot import ClassicSlot  # noqa: E402
from lfc_source_contract.slot import Slot  # noqa: E402

from zerobus_debezium import control, destination, engines, remote_schema, settings, workspace  # noqa: E402
from zerobus_debezium import snaps as snap_rules  # noqa: E402

RUN_ONLY = ("slot-host", "source-schema", "tables", "connection")   # a run's; --cleanup needs only the names


def schemas_of(text: str | None) -> list:
    """--source-schema's schemas: a comma-separated list, in order (one schema is a list of one)."""
    return [s.strip() for s in (text or "").split(",") if s.strip()]


def schema_table(dest: str) -> tuple:
    """(schema, table) of a destination in the log: its last two parts, prefix.schema.table."""
    parts = dest.rsplit(".", 2)
    return parts[-2], parts[-1]


def add_args(ap) -> None:
    """The flags both routes take: the workspace, the source and its tables, the snapshot, the rounds."""
    for k in ("profile", "schema", "engine", "slot-name"):
        ap.add_argument(f"--{k}", required=True)
    for k in RUN_ONLY:
        ap.add_argument(f"--{k}")
    ap.add_argument("--catalog", help="default: the workspace's (lfc_rest.target_catalog)")
    ap.add_argument("--cleanup", action="store_true", help="remove what this producer made, and stop")
    ap.add_argument("--with-schema", action="store_true", help="with --cleanup: the route's schema too (its change "
                                                                "log, Volume and control tables): a schema of the run's own")
    ap.add_argument("--classic-cluster", default="", help="the source on this classic cluster's driver (a name or id: "
                    "lfc-source-classic), not on --slot-host; its slot record is the engine's (--classic-slot). Test and debug only, not production: lfc-source-classic's SKILL.md.")
    ap.add_argument("--classic-slot", default="", help="with --classic-cluster: the slot record's name (default: the "
                                                        "engine)")
    ap.add_argument("--source-catalog", default="", help="a source catalog file (lfc_source_catalog.source_file, "
                    "a /Volumes/... path or a local one): the columns, keys and introspection read from it, not "
                    "through --connection (a source no UC connection reaches: one on a classic cluster; PostgreSQL's "
                    "dialect: remote_schema.FILE_ENGINES)")
    ap.add_argument("--database", default="", help="SQL Server, MySQL, PostgreSQL, CockroachDB, Db2: the tables' database")
    ap.add_argument("--service", default="", help="Oracle: the PDB (the connector's pdb.name, QBC's catalog)")
    ap.add_argument("--keys", default="", help="table=col1+col2,...: each table's key; default: its primary key "
                                                "through --connection (remote_schema), none for a keyless table")
    ap.add_argument("--precision", default="", help="col=digits,...: a temporal column's digits of fraction where "
                                                     "they aren't 6 (Debezium's unit follows them)")
    ap.add_argument("--volume", default="debezium")
    ap.add_argument("--log-table", default="cdc_log", help="the change log's table in --schema (FlowThrough: a landing's "
                    "cdc_log_<landing> when the deployment has more than one landing)")
    ap.add_argument("--publication", default="", help="PostgreSQL: the publication with the tables")
    ap.add_argument("--slot-key", default="~/.ssh/lfc_slot_ed25519")
    ap.add_argument("--admin-key", help="the VM admin login, for an engine with shell setup steps (Db2)")
    ap.add_argument("--admin-user", default="azureuser")
    ap.add_argument("--owner", help="your owner name on the VM (the container's name), for shell steps")
    ap.add_argument("--capture", action="store_true", help="set up change capture on the tables first")
    ap.add_argument("--restart-ok", action="store_true", help="the capture may restart the database (Db2's ASN)")
    ap.add_argument("--snap", choices=tuple(snap_rules.WIRED["workspace"]),
                    help="the snapshot method (lfc_change_source.snapshot): qbc, a query-based pipeline through "
                         "--connection (the engine's own type); jdbc, Spark's jdbc read in a job through --connection "
                         "(TYPE JDBC); remote_query, each table read on the warehouse through --connection; default: "
                         "the engine's (snaps.default_snap)")
    ap.add_argument("--change-source-package", help="the jdbc snapshot's lfc_change_source wheel or archive")
    ap.add_argument("--jdbc-notebook", default="", help="the jdbc snapshot's notebook (default: beside --notebook)")
    ap.add_argument("--host", help="with --user: the database's address (else the slot's up gives the login)")
    ap.add_argument("--port", type=int)
    ap.add_argument("--user", help="Debezium's login, instead of the slot's lfc_user (Oracle: c##dbzuser)")
    ap.add_argument("--password-file", help="--user's password: a file (0600)")
    ap.add_argument("--password-env", help="--user's password: this environment variable of the run (set from a "
                                           "secret file by the caller, never on the command line)")
    ap.add_argument("--password-container-env", help="--user's password: this variable in the database's container, "
                                                      "read through the VM admin login (Informix's informix)")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--round-wait", type=int, default=90, help="seconds between silver rounds")
    ap.add_argument("--keep-running", action="store_true", help="leave Debezium streaming at the end")
    ap.add_argument("--observe", type=int, default=0, help=snap_rules.OBSERVE)
    ap.add_argument("--verify", action="store_true", help="each round: every silver table against the snapshot and "
                                                          "the log up to the round's position (combine.current_sql)")
    ap.add_argument("--small-max-bytes", type=int, help="a table's snapshot this size or less is taken by "
                    "remote_query on the warehouse, a bigger one by qbc's pipeline (routing's snapshot_small_bytes, "
                    "default 1 GiB)")
    ap.add_argument("--max-lag-s", type=int, default=60, help="before each round: the producer's newest events at most "
                                                                "this far behind their commit at the source (caught up)")
    ap.add_argument("--catch-up-s", type=int, default=900, help="how long a round waits for that, then claims it failed")
    ap.add_argument("--dashboard", action=argparse.BooleanOptionalAction, default=True,
                    help="the FlowThrough dashboard on the silver schema, after the first round (lfc_log_silver.dashboard; "
                         "on by default, every engine: --no-dashboard for none)")


def connection_refused(conn: dict, how: str, engine: str) -> str:
    """Why --connection (its UC record) can't take the snapshot method `how`: jdbc reads through a TYPE JDBC one, qbc
    through the engine's own type (federation.TYPES), remote_query through the type it reads the engine with
    (remote_schema.CONN_TYPE: CockroachDB's is POSTGRESQL), or ''."""
    want = ("JDBC" if how == "jdbc" else remote_schema.CONN_TYPE.get(engine, "POSTGRESQL") if how == "remote_query"
            else federation.TYPES.get(engine, ""))
    got = conn.get("connection_type", "")
    return "" if got == want else (f"--connection {conn.get('name')}: {got or 'no'} type, and --snap {how} reads "
                                   f"through a {want or 'supported'} one")


def positions(wh, log: str, seq: str, dests: dict) -> dict:
    """{table: its newest event's position in the log}, read just before the snapshot: the snapshot's position. Changes
    after it are applied on the snapshot; those before it are in it already. A keyed table's later changes carry whole
    rows, so one landing during the snapshot's read reapplies harmlessly; a keyless table's insert in that window counts
    twice (a short window: the snapshot runs right after)."""
    out = {}
    for t, d in dests.items():
        v = wh.sql(f"SELECT max({SEQUENCES[seq]}) FROM {log} WHERE destination = '{d}'").collect()[0][0]
        out[t] = Position(seq, str(v)) if v is not None else None
    return out


def check(wh, silver_schema: str, srcs: dict, snaps: dict, to, at: dict) -> dict:
    """{table: (extra, missing)}: silver against the snapshot at its position and the log up to `to`
    (combine.current_sql)."""
    out = {}
    for t, s in srcs.items():
        want = combine.current_sql(s, f"SELECT * FROM {snaps[t]}", at.get(t), to)
        cols = ", ".join(f"`{c}`" for c in s.columns)
        have = f"{silver_schema}.`{t}`"
        out[t] = tuple(int(wh.sql(f"SELECT count(*) FROM ((SELECT {cols} FROM {x}) EXCEPT ALL (SELECT {cols} FROM {y}))")
                           .collect()[0][0]) for x, y in ((have, f"({want})"), (f"({want})", have)))
    return out


def landed(wh, log: str, prefix: str, targets: list, max_lag_s: int, catch_up_s: int, alive=None,
           first_s: int = 600, sleep=time.sleep, lag=None) -> tuple[dict, list]:
    """({key: its destination in the log}, the keys with no event yet) for targets [(key, schema, table)]: the source's
    first event (up to first_s), then everything it had sent once the producer caught up (caught_up). A table with no
    change yet gets its destination beside a landed one of its schema (one source schema, one path), and no event: its
    snapshot's position is the start of its log, every later change applied over it (a whole row; a keyless table's
    kept as a set). No event at all: {}."""
    end, dests = time.time() + first_s, {}
    while not dests and time.time() < end:
        dests = workspace.destinations(wh, log, prefix, targets)
        if not dests:
            sleep(20)
    if dests and len(dests) < len(targets):
        caught_up(wh, log, prefix, max_lag_s, catch_up_s, alive=alive, sleep=sleep, lag=lag)
        dests = workspace.destinations(wh, log, prefix, targets)
    quiet = [k for k, _, _ in targets if k not in dests]
    if dests and quiet:
        path = {}
        for k, sc, _ in targets:
            if k in dests:
                path.setdefault(sc, dests[k].rsplit(".", 1)[0])
        for k, sc, t in targets:
            if k in quiet:
                dests[k] = f"{path.get(sc, f'{prefix}.{sc}')}.{t}"
    return dests, quiet


def stop_on_term() -> None:
    """SIGTERM ends this process as an exit (SystemExit), so a route's finally still stops its producer; Python's
    default ends it at once, the producer left running."""
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


def lag_s(wh, log: str, prefix: str) -> tuple[float | None, float | None]:
    """(lag, idle) in seconds for this producer: lag, its newest event's send time (the envelope's ts_ms) less the
    newest commit time it has sent (source.ts_ms, every Debezium connector's): near 0 while it keeps up, large while
    it sends a backlog; idle, how long since it last sent an event (the warehouse's clock). None before any event."""
    r = wh.sql(f"SELECT max(CAST(value:ts_ms AS BIGINT)), max(CAST(value:source.ts_ms AS BIGINT)), "
               f"unix_millis(current_timestamp()) FROM {log} WHERE startswith(destination, '{prefix}.')").collect()[0]
    if r[0] is None or r[1] is None:
        return None, None
    return (int(r[0]) - int(r[1])) / 1000, (int(r[2]) - int(r[0])) / 1000


def resolved_lag_s(wh, log: str, prefix: str) -> tuple[float | None, None]:
    """(lag, None) for a producer whose transport marks how far every change has arrived (a CockroachDB changefeed's
    RESOLVED, landed as rows): lag, the warehouse's clock less the oldest of its tables' newest marks (every table's
    changes up to it are in the log), near the mark's interval while it keeps up; never idle (the marks go on while
    the source is quiet). None before every table has a mark."""
    r = wh.sql(f"SELECT min(m), count(*), unix_millis(current_timestamp()) FROM (SELECT destination, "
               f"max(CAST(split_part({RESOLVED['hlc']}, '.', 1) AS BIGINT)) AS m FROM {log} WHERE "
               f"startswith(destination, '{prefix}.') AND operation = 'resolved' GROUP BY destination)").collect()[0]
    return (None, None) if r[0] is None else ((int(r[2]) - int(r[0]) // 1_000_000) / 1000, None)


def caught_up(wh, log: str, prefix: str, max_lag_s: int, timeout_s: int, alive=None, quiet_s: int = 30,
              sleep=time.sleep, lag=None) -> tuple[bool, str, int]:
    """Wait until the producer has caught up with its source, up to timeout_s: its lag at most max_lag_s (it keeps
    up), or nothing sent for quiet_s while it still runs (alive(): it has sent everything there was; the source went
    quiet). A producer sending a backlog is never idle, and a stopped one fails alive(). lag: the producer's
    (lag, idle) reader, lag_s (Debezium's envelope) by default. (caught up, why, waited)."""
    t0, read = time.time(), lag
    while True:
        lag, idle = (read or lag_s)(wh, log, prefix)
        waited = int(time.time() - t0)
        if lag is not None and lag <= max_lag_s:
            return True, f"{lag} s behind its source (at most {max_lag_s} s)", waited
        if idle is not None and idle >= quiet_s and (alive is None or alive()):
            return True, f"nothing to send for {idle:.0f} s, still running (its last {lag} s behind: the source is quiet)", waited
        if waited >= timeout_s:
            return False, f"{lag} s behind its source (at most {max_lag_s} s), idle {idle} s", waited
        sleep(15)


def round_to(marks: list, seq: str):
    """A round's position from its tables' watermarks: the newest, for one stream's (every table's events up to it are
    in); the oldest, for marks each table's transport gives on its own (a changefeed a table: RESOLVED), so no table is
    read past what has arrived of it. Numbers by length then digits (text would put 9 after 10); the TEXT kinds are
    fixed-width, so the same key orders them too."""
    pick = min if seq in RESOLVED else max
    return pick(marks, key=lambda x: (len(x.value), x.value))


def login_password(a, slot) -> str:
    """--user's password: from --password-file, --password-env (a variable the caller set) or
    --password-container-env (read in the database's container)."""
    if a.password_file:
        with open(os.path.expanduser(a.password_file)) as f:
            return f.read().strip()
    if a.password_env:
        if not os.environ.get(a.password_env):
            raise SystemExit(f"--password-env {a.password_env}: the variable isn't set (or is empty)")
        return os.environ[a.password_env]
    if a.password_container_env:
        return slot.container(f"printenv {a.password_container_env}", a.admin_key, a.owner).strip()
    raise SystemExit("--user needs --password-file, --password-env or --password-container-env")


def claim(results: list, engine: str, cid: str, ok, detail: str) -> None:
    """One claim's record in results ({claim, ok, detail}, the run's report) and its PASS or FAIL line on stdout. The
    route's claims and bronze_rounds's are made here, so both print the same line."""
    results.append({"claim": cid, "ok": bool(ok), "detail": detail})
    print(f"{'PASS' if ok else 'FAIL'} {engine} {cid}: {detail}", flush=True)


class Route:
    """One producer's run, whichever host runs Debezium: the settings checked, the workspace signed in, and the names
    of what it makes (kind: the producer's name's prefix, "dbz" in the workspace, "dbzvm" on a host)."""

    def __init__(self, a, kind: str, entry: str):
        missing = [f"--{k}" for k in RUN_ONLY if not a.cleanup and getattr(a, k.replace("-", "_")) is None
                   and not (k == "connection" and getattr(a, "source_catalog", ""))   # a catalog file: no connection
                   and not (k == "slot-host" and (getattr(a, "classic_cluster", "") or getattr(a, "password_key", "")))]
        # a classic cluster, or an outside source's connection login (no VM): no slot host
        if missing:
            raise SystemExit(f"{entry}: {' '.join(missing)} (or --cleanup)")
        if snap_rules.observe_refused(a.observe, a.rounds):
            raise SystemExit(snap_rules.observe_refused(a.observe, a.rounds))
        self.a, self.kind, self.entry = a, kind, entry
        self.schemas = schemas_of(getattr(a, "source_schema", None))   # --cleanup names none
        self.schema = self.schemas[0] if self.schemas else ""   # the readers that take one schema (columns, introspection)
        if len(self.schemas) > 1 and not a.cleanup:
            if getattr(a, "classic_snapshot", None) not in ("debezium", "jdbc"):
                raise SystemExit(f"{entry}: several --source-schema need --classic-snapshot (debezium or jdbc: each reads "
                                 "every schema; a snapshot through a connection reads one schema)")
            if getattr(a, "rounds", 0):
                raise SystemExit(f"{entry}: several --source-schema need --rounds 0 (the route's own silver reads one "
                                 "schema; fan-in builds the silver from the log)")
        self.e = engines.get(a.engine)
        try:   # checked before Debezium starts
            self.how = engines.snapshot_method(self.e.name, a.change_source_package, a.snap)
        except ValueError as x:
            raise SystemExit(str(x)) from None
        self.api = Rest.connect(a.profile)
        try:
            self.catalog = target_catalog(self.api, a.catalog)
        except ValueError as x:
            raise SystemExit(f"{entry}: {x}") from None
        name = f"{kind}-{a.engine}-{a.slot_name}"
        tag = f"{kind}_{a.slot_name.replace('-', '_')}"
        self.names = {"name": name, "prefix": name.replace("-", "_"), "tag": tag, "pw_key": f"{a.slot_name}-{kind}-password",
                      "snap": snap_rules.apart(f"{a.schema}_snap_{tag}", self.how),   # jdbc's beside qbc's tables
                      "silver": f"{a.schema}_silver_{tag}", "pipeline": f"{name}-{a.schema.replace('_', '-')}-snapshot",   # a run's own
                      "folder": f"/Volumes/{self.catalog}/{a.schema}/{a.volume}/{name}"}
        self.results: list = []
        self.dash: dict = {}
        self.log = self.wh = None
        self.seq, self.lag = self.e.seq, None   # the log's order and lag reader (Debezium's; a changefeed's: hlc)
        self.before_images: bool | None = None   # the transport's own say (run_cdf: diff), else the snapshot's

    def claim(self, cid: str, ok, detail: str) -> None:
        claim(self.results, self.a.engine, cid, ok, detail)

    def slot(self):
        """The source's slot database: on --classic-cluster's driver (ClassicSlot, its files in a Volume), else on
        --slot-host (Slot, over ssh). One a run: close_slot() closes a classic one's context."""
        if getattr(self, "_slot", None) is None:
            a = self.a
            if getattr(a, "classic_cluster", ""):
                from lfc_rest import compute
                c = compute.find(self.api, a.classic_cluster) or {"cluster_id": a.classic_cluster}
                self._slot = ClassicSlot(self.api, c["cluster_id"], a.classic_slot or a.engine)
            else:
                self._slot = Slot(a.slot_host or "", a.slot_name, key=a.slot_key, owner=a.owner,
                                  admin_user=a.admin_user)
        return self._slot

    def close_slot(self) -> None:
        s = getattr(self, "_slot", None)
        if s is not None and hasattr(s, "close"):
            s.close()

    @property
    def source_host(self) -> str:
        """Where the source runs, as a claim says it."""
        a = self.a
        return f"classic cluster {a.classic_cluster}" if getattr(a, "classic_cluster", "") else (a.slot_host or "")

    def prepare(self) -> tuple[dict, dict]:
        """The connection checked, the warehouse, each table's key, the source's login (capture set up with
        --capture), and the change log with its grants: (conn, login), Debezium's login (Oracle: LogMiner's user)."""
        a, e = self.a, self.e
        self.tables = [t.strip() for t in a.tables.split(",") if t.strip()]
        self.keys = {k: [c for c in v.split("+") if c] for k, v in (x.split("=", 1) for x in a.keys.split(",") if x)}
        self.precision = {k.lower(): int(v) for k, v in (x.split("=", 1) for x in a.precision.split(",") if x)}
        self.table_precision: dict = {}   # {table: {column: digits}} read from the source
        if a.connection:
            why = connection_refused(uc.connection(self.api, a.connection), self.how, e.name)
            if why:   # checked before Debezium starts too
                raise SystemExit(why)
        elif not self.catalog_file():
            raise SystemExit("--connection, or --source-catalog for a source no UC connection reaches")
        self.wh = Warehouse.pick(self.api)
        self.kinds: dict = {}   # {table: {column: kind}}: a time of day, a CHAR: what its stored type doesn't say
        cols = self.columns_read(set(self.tables))
        if cols is not None:   # the source's columns (not through a TYPE JDBC connection)
            self.kinds = {t: remote_schema.column_kinds(cs) for t, cs in cols.items()}
        if not self.keys and cols is not None:   # each table's primary key
            self.keys = {t: k for t, k in remote_schema.keys(cols).items() if k}
            print(f"keys through {a.source_catalog or a.connection}: {self.keys or 'none'}; keyless: "
                  f"{', '.join(t for t in self.tables if t not in self.keys) or 'none'}", flush=True)
        if cols is not None:   # each temporal column's digits, where the events' unit depends on them (--precision wins)
            got = {} if self.catalog_file() else remote_schema.precision(   # a file's dialect: microseconds
                self.wh, e.name, a.connection, a.database or a.service, self.schema, pdb=a.service)
            for (t, c), p in got.items():
                if t in self.tables:
                    self.table_precision.setdefault(t, {})[c.lower()] = p
        if getattr(a, "password_key", ""):   # an outside source: the connection's login (its password is a key in the scope)
            opts = (uc.connection(self.api, a.connection) or {}).get("options") or {}
            conn = {"host": a.host or opts.get("host"), "port": int(a.port or opts.get("port") or 0),
                    "user": a.user or opts.get("user"), "password": ""}
            if not (conn["host"] and conn["port"] and conn["user"]):
                raise SystemExit(f"--connection {a.connection}: no host, port or user in its options (give --host --port --user)")
        else:   # the source's slot database (a classic cluster's, or --slot-host's VM) gives or checks the login
            slot = self.slot()
            if a.user:   # a login of your own: no slot up (on a long-running demo database it re-applies lfc_user)
                conn = {"host": a.host, "port": a.port, "user": a.user, "password": login_password(a, slot)}
            else:
                info = slot.up(a.engine, over_limit=True)   # running already: up only gives its login
                conn = {"host": info["host"], "port": info["port"], "user": info["user"], "password": info.pop("password")}
        for k, v in (("database", a.database), ("service", a.service), ("owner", self.schema),
                     ("publication", a.publication)):
            if v:
                conn[k] = v
        if a.capture:
            self.slot().setup([s for sc in self.schemas for s in e.capture(conn, sc, self.tables, restart=a.restart_ok)],
                              admin_key=a.admin_key, owner=a.owner)
            self.claim("capture", True, "change capture on " + ", ".join(f"{sc}.{','.join(self.tables)}"
                                                                         for sc in self.schemas))
        login = dict(conn, user="c##dbzuser") if a.engine == "oracle" and not a.user else conn   # LogMiner's user
        return conn, login

    def change_log(self, principal: str, table: str = "cdc_log") -> str:
        self.log = destination.change_log(self.wh, self.catalog, self.a.schema, principal=principal, table=table)
        return self.log

    @property
    def control(self) -> str:
        """The route's schema (quoted): its change log and the control tables the config pages read."""
        return destination.q(self.catalog, self.a.schema)

    def configure(self) -> None:
        """Before the producer starts: the source introspected and routing round 1 planned (control), the silver
        schema with its own cdc_log view, and the dashboard deployed with its config pages (Plan, Decisions,
        Introspection, Runs); its monitoring pages are added after the first silver round. Each failure is a claim."""
        a, n, wh = self.a, self.names, self.wh
        silver = destination.q(self.catalog, n["silver"])
        try:
            for q in control.ddl(self.control):
                wh.sql(q)
            runs = control.introspect(wh, self.control, self.source_name, self.e.name,
                                      a.database or a.service, self.schema, a.service,
                                      by=self.api.me()["userName"], doc=self.catalog_file())
            bad = [r for r in runs if r.get("status") != "ok"]
            if bad:
                raise RuntimeError(f"introspection: {bad[0].get('error')}")
            self.plan = self.replan()
            rows = {t["name"] if isinstance(t, dict) else t: t for t in self.plan.get("tables", [])}
            self.claim("config", True, f"introspection {[r.get('run') for r in runs]}, plan round "
                                       f"{self.plan.get('round')}: {len(rows)} plan rows")
        except ImportError:   # this interpreter lacks a package (sqlglot): the run can't go on, and it isn't the source's
            raise
        except Exception as x:  # noqa: BLE001 -- the run goes on without its config pages and without silver
            self.plan = None
            self.claim("config", False, f"{type(x).__name__}: {str(x)[:400]} (no plan: the silver rounds, which carry "
                                        "out the routing plan, are skipped)")
        if not getattr(a, "under_flowthrough", False):   # FlowThrough's silver job is the applier there
            workspace.fresh_schema(wh, silver)
            workspace.own_log(wh, silver, self.log, n["prefix"])   # the dashboard's cdc_log: this producer's events
            if a.dashboard:
                self.deploy_dashboard()

    def scope_prefix(self) -> str:
        """The destinations' prefix the plan reads: each schema's own (one schema: "<prefix>.<schema>.")."""
        if len(self.schemas) == 1:
            return f"{self.names['prefix']}.{self.schema}."
        return f"{self.names['prefix']}."

    def replan(self) -> dict:
        """The next routing round (control.plan): the source's latest introspection and the events its log showed
        since the last round, under the run's policy (plan_policy). The plan in force, the one silver carries out."""
        pol = self.plan_policy() or None
        plan = control.plan(self.wh, self.control, self.source_name, self.log,
                            self.scope_prefix(), policy=pol,
                            tables=list(self.tables))   # the run's tables in scope, not every one in the schema
        summary, problems = rounds.plan_check(plan, self.tables, pol)   # checked before anything is built on it
        self.claim(f"plan-{plan.get('round')}", not problems, summary + "".join(f"; {p}" for p in problems))
        return plan

    def plan_policy(self) -> dict:
        """The routing policy's settings the run decides: its engine (what a method can take, and its export's
        files: routing_plan.snapshot_export), whether a keyless table's changes carry before images (kept by its whole
        row), the small tables' size (--small-max-bytes), and, when the run
        takes one method for every table (--snap, or run_cdf's export: how "files"), that method, so the plan (and the
        dashboard) says what the run does instead of a choice by size."""
        out = {"engine": self.e.name, "keyless_whole_row": bool(self.before),
               **({"snapshot_small_bytes": self.a.small_max_bytes} if self.a.small_max_bytes else {})}
        if self.a.snap or self.how == "files":
            out.update(snapshot_method=snap_rules.SNAP_METHOD[self.how], snapshot_small="")
        return out

    def methods(self) -> dict:
        """{snapshot method: [tables]}: each table's from the plan (routing's snapshot_by: remote_query for a small
        table, qbc for a big one), else the run's; a method the workspace doesn't take for the engine falls back to
        the run's (said)."""
        a, out = self.a, {}
        planned = {}
        if self.plan and not a.snap:   # --snap: the run's method for every table
            planned = {r[0].lower(): r[1] for r in self.wh.sql(
                f"SELECT tbl, snapshot_by FROM {self.control}.routing_plan WHERE round = "
                f"(SELECT max(round) FROM {self.control}.routing_plan)").collect()}
        for t in self.tables:
            m = planned.get(t.lower()) or self.how   # the plan keys a table by its lower-case name (classify)
            try:
                m = engines.snapshot_method(self.e.name, a.change_source_package, m)
            except ValueError as x:
                print(f"{t}: the plan's {m} not taken here ({x}): {self.how}", file=sys.stderr)
                m = self.how
            out.setdefault(m, []).append(t)
        return out

    @property
    def source_name(self) -> str:
        """The source's name in the control tables (introspection, plan, runs): its UC connection's, else (a catalog
        file, no connection) the producer's own."""
        return self.a.connection or self.names["name"]

    def catalog_file(self) -> dict | None:
        """--source-catalog's file (lfc_source_catalog.source_file), read once: a /Volumes path through the Files API,
        else a local file; None without one."""
        path = getattr(self.a, "source_catalog", "")
        if not path:
            return None
        if getattr(self, "_catalog_doc", None) is None:
            from lfc_source_catalog import source_file
            if path.startswith("/Volumes/"):
                text = self.api.download(path).decode()
            else:
                with open(os.path.expanduser(path)) as f:
                    text = f.read()
            self._catalog_doc = source_file.loads(text)
        return self._catalog_doc

    def schema_doc(self) -> dict | None:
        """The source's schema in statschema's canonical form (the producer contract's _schema/schema.yaml): the source
        catalog file's, else the plan's own introspection through --connection (introspect, remote_query: the reader
        configure() runs). None with neither."""
        doc = self.catalog_file()
        if doc is not None:
            from lfc_source_catalog import source_file
            return source_file.documents(doc)[0]
        if not self.a.connection:
            return None
        from lfc_source_catalog import introspect
        schema, _ = introspect.introspect(self.wh, self.a.connection, self.e.name, self.a.database or self.a.service,
                                          self.schema, self.a.service, via="remote_query")
        return schema

    def columns_read(self, tables=None, schema: str | None = None) -> dict | None:
        """{table: [{"name", "type", "pk", "default"}]} of the source's schema (default: the first): from --source-catalog's
        file, else through the connection (remote_schema); None through a TYPE JDBC one (it can't run remote_query)."""
        a, doc, sc = self.a, self.catalog_file(), schema or self.schema
        if doc is not None:   # another tenant's schema than the file's: its tables share the file's columns
            shared = len(self.schemas) > 1 and str(doc["schema"]) != sc
            return remote_schema.columns_of(remote_schema.file_rows(doc, None if shared else sc), tables)
        if self.how == "jdbc":
            return None
        return remote_schema.columns(self.wh, self.e.name, a.connection, a.database or a.service, sc,
                                     tables=tables, pdb=a.service)

    def targets(self) -> list:
        """(key, schema, table) of each table of each schema. The key is the table's name for one schema, else
        schema__table (the gateway route's name for a tenant's table)."""
        many = len(self.schemas) > 1
        return [(f"{s}__{t}" if many else t, s, t) for s in self.schemas for t in self.tables]

    def source_columns(self) -> dict | None:
        """{table: the source's columns now} (columns_read: a catalog file's are as it was read): a column the
        source dropped is drift then, whatever its events still carry. None when it can't be read (said)."""
        try:
            got = self.columns_read(set(self.tables))
            if got is None:
                return None
            return {t: [c["name"] for c in cs] for t, cs in got.items()}
        except Exception as x:  # noqa: BLE001 -- the round goes on with the events' drift only
            print(f"source columns not read: {str(x)[:200]}", file=sys.stderr)
            return None

    def deploy_dashboard(self) -> None:
        """The dashboard on the silver schema, over its own cdc_log, with the route's control tables (deployed again
        once silver has its state: a page whose tables aren't there yet is left out)."""
        try:
            url = dashboard.deploy(self.api, self.wh.id, self.catalog, self.names["silver"],
                                   routing=f"{self.catalog}.{self.a.schema}" if self.plan else None)
            self.dash = {self.names["silver"]: url}
            print(f"dashboard {self.catalog}.{self.names['silver']}: {url}", file=sys.stderr, flush=True)
        except Exception as x:  # noqa: BLE001 -- a dashboard never fails a run
            print(f"dashboard skipped: {type(x).__name__}: {str(x)[:300]}", file=sys.stderr)

    def started(self, action: str, ok: bool, error: str = "") -> None:
        """The producer's start in cdc_runs (the Runs page)."""
        try:
            control.capture_run(self.wh, self.control, self.source_name, self.log, len(self.tables), action,
                                "ok" if ok else "failed", error)
        except Exception as x:  # noqa: BLE001
            print(f"cdc_runs: {x}", file=sys.stderr)

    @property
    def before(self) -> bool:
        """Before images in the events: the snapshot is a replay read (its rows' changes replay over it), so a keyless
        table is kept by its whole row (CockroachDB's changefeed: include.diff). A route whose transport always
        carries them says so (before_images)."""
        return self.how in settings.REPLAY_SNAPS if self.before_images is None else self.before_images

    def rounds(self, producer, notebook: str = "", alive=None, snapshot=None) -> None:
        """Once the producer streams: each table's first change in the log, the snapshot at its position, the CDC
        layer, the silver rounds (--verify, --dashboard). snapshot: the route's own, instead of one through the
        connection (run_cdf: the source's export at the changefeeds' cursor), a callable of the destinations giving
        {"tables": {table: snapshot table}, "rows", "took", "at": {table: its position}}. Each failure is a failed
        claim."""
        a, e, n, wh, log = self.a, self.e, self.names, self.wh, self.log
        silver_schema = destination.q(self.catalog, n["silver"])
        dests, quiet = landed(wh, log, n["prefix"], self.targets(), a.max_lag_s, a.catch_up_s, alive, lag=self.lag)
        self.claim("changes-landed", bool(dests), f"destinations {dests}" + (
            f"; no change yet, so their snapshot is at the start of their log: {quiet}" if quiet else ""))
        if not dests:
            return
        if snapshot:
            got_s = snapshot(dests)
            snaps, rows, took, at = got_s["tables"], got_s["rows"], got_s["took"], got_s["at"]
            try:   # the Runs page: each table's snapshot, as the connection's methods record theirs
                control.snapshot_runs(wh, self.control, self.source_name, snap_rules.SNAP_METHOD[self.how],
                                      {"tables": snaps, "rows": rows, "state": "COMPLETED",
                                       "seconds": got_s.get("seconds")}, at)
            except Exception as x:  # noqa: BLE001
                print(f"snapshot_runs: {x}", file=sys.stderr)
        else:
            at = positions(wh, log, self.seq, dests)   # the snapshot's position: each table's newest event, before it
            snaps, rows, took = {}, {}, {}
        for how, group in ({} if snapshot else self.methods()).items():   # qbc's pipeline for the big tables only, remote_query the small
            if not a.connection:   # a catalog file's source: only a snapshot of the producer's own (run_cdf's files)
                raise SystemExit(f"the {how} snapshot reads through --connection; with --source-catalog alone, the "
                                 "producer's own snapshot (run_cdf without --snap: its export)")
            got_s = workspace.snapshot(self.api, wh, e.name, how, a.connection, self.catalog, n["snap"], n["pipeline"],
                                       {t: (a.database or a.service, self.schema, t) for t in group}, self.keys,
                                       a.jdbc_notebook or f"{os.path.dirname(notebook)}/jdbc_snapshot",
                                       a.change_source_package)
            ev = workspace.pipeline_events(wh, got_s["pipeline_id"]) if got_s.get("pipeline_id") else None
            if got_s["state"] != "COMPLETED":
                why = "; ".join((ev or {}).get("errors", [])[:3]) or got_s.get("error") or ""
                raise RuntimeError(f"{how} snapshot {got_s['state']}: {got_s['link']} {why}")
            snaps.update(got_s["tables"])
            rows.update(got_s.get("rows") or {t: None for t in group})
            took[how] = f"{len(group)} table(s) in {got_s.get('seconds')} s" + (f" ({got_s['link']})" if got_s.get("link") else "")
            if ev:   # the pipeline's own event log: each flow's last status, and any warning
                took[how] += f", flows {ev['flows']}" + (f", {len(ev['errors'])} warning(s): {ev['errors'][0]}"
                                                         if ev["errors"] else "")
            try:   # the Runs page: each table's snapshot
                control.snapshot_runs(wh, self.control, self.source_name, how, got_s, at)
            except Exception as x:  # noqa: BLE001
                print(f"snapshot_runs: {x}", file=sys.stderr)
        try:   # the Runs page: the silver rounds' start
            control.ingestion_run(wh, self.control, self.source_name, (self.plan or {}).get("round") or 0, log, snaps)
        except Exception as x:  # noqa: BLE001
            print(f"ingestion_runs: {x}", file=sys.stderr)
        self.claim("snapshot", True, f"{took}: {rows}")
        if getattr(a, "under_flowthrough", False):   # the contract is written; the silver job reads the log and it
            self.claim("silver-1", True, "FlowThrough's silver job carries the rounds out (no silver here)")
            return
        srcs = {t: workspace.cdc_source(e, log, n["prefix"], t, d, self.keys.get(t, []),
                                        workspace.columns_of(wh, snaps[t]),
                                        {**self.table_precision.get(t, {}), **self.precision}, self.before,
                                        seq=self.seq, kinds=self.kinds.get(t))
                for t, d in dests.items()}
        if self.plan is None:   # configure's plan failed (its claim says why): silver carries out a plan, none here
            self.claim("silver-1", False, "no routing plan (the config claim failed), so no silver round")
            return
        for i in range(a.rounds):
            if i:
                time.sleep(a.round_wait)   # the source's changes go on; the next round picks them up
            ok, why, waited = caught_up(wh, log, n["prefix"], a.max_lag_s, a.catch_up_s,
                                        alive=alive, lag=self.lag)
            self.claim(f"caught-up-{i + 1}", ok, f"the producer {why}, after {waited} s")
            marks = [m for m in (s.watermark(wh) for s in srcs.values()) if m is not None]   # None: no event yet
            to = round_to(marks, self.seq)
            try:   # one decider: the round carries out this routing round's plan (its rates from the log so far)
                self.plan = self.replan()
                routes = routing.from_plan(self.plan.get("tables") or {}, {t: s.fq for t, s in srcs.items()})
            except Exception as x:  # noqa: BLE001 -- no plan, no round: never one decided here instead
                self.claim(f"silver-{i + 1}", False, f"routing round: {type(x).__name__}: {str(x)[:400]}")
                return
            got = workspace.silver_step(wh, silver_schema, srcs, to, a.engine, self.how, log,
                                        {t: {"snapshot_table": snaps[t], "position": at.get(t)} for t in srcs},
                                        a.observe, self.source_columns(), routes)
            if a.dashboard and i == 0:   # silver has its state now: the monitoring pages too
                self.deploy_dashboard()
            built = {t: s for t, s in srcs.items() if t not in got.get("left_out", ())}   # --observe: keyless wait
            rows = {t: int(wh.sql(f"SELECT count(*) FROM {silver_schema}.`{t}`").collect()[0][0]) for t in built}
            wait = f"; no silver yet (keyless): {got['left_out']}" if got.get("left_out") else ""
            at_ = f"observing (views), against the whole log{wait}" if "observing" in got else f"at {to}"
            rd = got.get("round") or {}   # flowthrough's _rounds row: the round's own time from what had landed
            at_ += f"; {rd.get('kind')} round {rd.get('seconds')} s, {rd.get('events')} new event(s)" if rd else ""
            at_ += f"; routing round {self.plan.get('round')}"
            if a.verify:   # an observed table is a view: the whole log, read in the same statement as its check
                bad = check(wh, silver_schema, built, snaps, None if "observing" in got else to, at)
                self.claim(f"silver-{i + 1}", all(b == (0, 0) for b in bad.values()),
                           f"routes {got['routes']} {at_}: (extra, missing) vs snapshot + log {bad}; rows {rows} after")
            else:
                self.claim(f"silver-{i + 1}", True, f"routes {got['routes']} {at_}: rows {rows}")

    def report(self) -> int:
        ok = all(x["ok"] for x in self.results)
        silver = destination.q(self.catalog, self.names["silver"])
        print(json.dumps({"engine": self.a.engine, "ok": ok, "producer": self.names["name"], "log": self.log,
                          "silver": silver, "dashboards": self.dash, "results": self.results}, indent=1))
        if not getattr(self.a, "under_flowthrough", False):
            print(f"kept: {silver}, {destination.q(self.catalog, self.names['snap'])}, the dashboard; remove them with "
                  f"--cleanup (the same --profile --catalog --schema --engine --slot-name --snap)", file=sys.stderr)
        return 0 if ok else 1

    def cleanup(self, folders: list = (), secrets: list = ()) -> int:
        """--cleanup: the workspace's side of what this producer made (workspace.cleanup); the change log, where other
        producers write too, and --connection, which was there already, stay."""
        n, whole = self.names, getattr(self.a, "with_schema", False)
        failed = workspace.cleanup(self.api, self.catalog, self.api.me()["userName"],
                                   [n["silver"], n["snap"], *([self.a.schema] if whole else [])],
                                   pipelines=[n["pipeline"]], folders=list(folders), secrets=list(secrets))
        for f in failed:
            print(f"cleanup: {f}", file=sys.stderr)
        kept = "the connection stays" if whole else "the change log and the connection stay"
        print(f"cleanup: {n['name']}: {'done' if not failed else f'{len(failed)} left'} ({kept})")
        return 1 if failed else 0
