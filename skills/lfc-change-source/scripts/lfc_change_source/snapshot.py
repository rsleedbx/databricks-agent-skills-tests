"""snapshot: every snapshot method, the engines each serves, and how it lines up with the log, in one registry. A run
picks a method by name (--snap); an engine a method can't serve is refused with the reason, before anything is made.

Whatever the method, a snapshot ends as the contract (docs/design-no-full-refresh.md): a Delta table with the source's
column names and types, and its position. So silver's rules don't depend on the method. Every method reads by replay,
the default: the change capture is running before the snapshot starts (a change of its own landed in the log, or a
position read before the export), and the source may change while it's read, at its usual isolation and with no
long transaction. The log's changes from that start replay over the snapshot, and each key's last change wins: the
log carries whole rows, so a change the snapshot already holds replays to the same row and one it missed is applied.
A table with no key is keyed by all its columns (lfc_routing.classify.keys).

The replay limit: SCD2 history. A key changed between the change capture's start and the read has its later value in
the snapshot, and its version before that change is in neither the snapshot nor the log while events carry no before
image (CockroachDB's changefeed without diff; Debezium's before dropped). Silver's current state is right; that key's
history starts at its first change after the capture started. An exact read keeps it, or before images in the log:
the key's version at the capture's start is the row before its first change after it, and a key created after it has
none (lfc_change_source.cdc_log CdcLog.before, lfc_log_silver history.at_position).

exact is an option where the engine can read as of a position T (the log's changes after T apply). It costs the
source for as long as the read runs (versions or undo kept from T), so it's never the default; `exact` says how and
what it costs.

    from lfc_change_source import snapshot
    snapshot.check("qbc", "db2")         # "qbc: db2: no query-based connector ..." ("" when it serves it)
    snapshot.default("db2")              # "jdbc": the first of PREFER the engine takes
    snapshot.METHODS["volume"].engines["mysql"].exact   # how an exact read goes, and its cost
    print(snapshot.table())              # the methods by engine, as markdown

status (of the replay read; exact_status of the exact one): tested (a recorded run, `ran` names the entry point),
built (code there, not run on this engine), to_build (possible, the code isn't there yet) or no (refused: `note` says
why and what to use; for an exact read, `exact` does).
"""
from __future__ import annotations

from dataclasses import dataclass, field

ENGINES = ("cockroachdb", "yugabytedb", "postgres", "mysql", "sqlserver", "oracle", "db2", "informix")
STATUS = ("tested", "built", "to_build", "no")


@dataclass(frozen=True)
class Cell:
    status: str
    note: str = ""          # how the replay read goes (or why it can't)
    ran: str = ""           # tested: where (an entry point)
    exact: str = ""         # the exact read, if the engine has one: how, and what it costs the source
    exact_status: str = ""  # one of STATUS, with exact
    exact_ran: str = ""
    export: str = ""        # a file method's: the files the source's export writes (EXPORTS), "" for a query


@dataclass(frozen=True)
class Method:
    name: str
    how: str
    module: str                       # where its code is
    engines: dict = field(default_factory=dict)   # {engine: Cell}; an engine left out is refused with `missing`
    missing: str = ""


_NO_QBC = "no query-based connector (Lakeflow Connect's: SQL Server, MySQL, Oracle, PostgreSQL); use jdbc"
_NO_FED = "no Unity Catalog connection type remote_query reads (POSTGRESQL, SQLSERVER, MYSQL, ORACLE); use jdbc"
_VM, _RUN = "zerobus_debezium.vm", "zerobus_debezium.bronze_rounds"
_ROUTES = "zerobus_debezium.run_in_vm, run_in_ws (2026-12-15, TPC-C on CockroachDB v25.4)"
_SHELL = "debezium-zerobus.sh (the shell route, since removed)"   # what only it ran, kept as history
_AOST = "AS OF SYSTEM TIME T: every version since T kept (garbage collection held) until the read ends"
_YB = "yb_read_time T: every version since T kept until the read ends"
_SCN = "AS OF SCN T: undo from T needed for the whole read (ORA-01555 when it's gone)"
_MYSQL = ("FLUSH TABLES WITH READ LOCK (writes stop a moment), then START TRANSACTION WITH CONSISTENT SNAPSHOT at the "
          "binlog position: InnoDB keeps undo for that one transaction until the export ends")

# a file method's export, by what it writes: routing_plan.snapshot_export, beside snapshot_by (how the files travel)
EXPORTS = ("parquet", "csv", "bcp", "backup", "tsv")

METHODS = {m.name: m for m in (
    Method("volume", "the source exports its tables to files on its host, uploaded to a UC Volume, copied once into "
           "Delta (intake.files)", "lfc_change_source.intake.files", {
               "cockroachdb": Cell("to_build", "EXPORT INTO PARQUET, no AS OF", exact=f"EXPORT ... {_AOST}",
                                   exact_status="tested", exact_ran=f"{_VM}, zerobus_debezium.run_cdf",
                                   export="parquet"),
               "yugabytedb": Cell("to_build", "COPY ... CSV", exact=f"COPY ... under {_YB}", exact_status="tested",
                                  exact_ran=_VM, export="csv"),
               "postgres": Cell("tested", "COPY ... CSV after the slot's LSN", _VM, export="csv"),
               "mysql": Cell("tested", "export.py (pymysql) after the binlog position, nothing writing", _VM,
                             exact=_MYSQL, exact_status="tested", exact_ran=_SHELL, export="csv"),
               "sqlserver": Cell("tested", "export.py (mssql-python) after the log's last LSN", _VM, export="csv"),
               "oracle": Cell("tested", "export.py (python-oracledb) after the SCN", _VM, exact=_SCN,
                              exact_status="to_build", export="csv"),
               "db2": Cell("tested", "export.py (ibm-db) after the ASN capture's synch point", _VM, export="csv"),
               "informix": Cell("tested", "export.py (informix driver) once Debezium streams: T is 0",
                                _VM, export="csv")}),
    Method("object_store", "the source writes its tables straight to cloud object storage with its own credential; "
           "Databricks reads them through a UC external location the workspace and the run's principal can read "
           "(intake.files, or intake.parquet_in_place: no copy)", "lfc_change_source.intake.files", {
               "cockroachdb": Cell("to_build", "EXPORT INTO PARQUET 'external://<connection>/...' (an external "
                                   "connection to s3, azure-blob or gs: its credential stays in the database), no AS "
                                   "OF (or a changefeed with initial_scan = 'only')",
                                   exact=f"EXPORT ... {_AOST}; read through an external volume on the same folder "
                                         f"(zerobus_debezium.vm --snap object_store; its export to azure-blob ran "
                                         f"live, read back with a SAS on classic compute; the volume step not yet: "
                                         f"no external location)",
                                   exact_status="built", export="parquet"),
               "sqlserver": Cell("to_build", "CREATE EXTERNAL TABLE AS SELECT (SQL Server 2022 and later, PolyBase "
                                 "export on): Parquet to Azure Blob / ADLS or S3-compatible storage", export="parquet"),
               "oracle": Cell("to_build", "DBMS_CLOUD.EXPORT_DATA (Autonomous Database; installed by hand elsewhere)",
                             export="parquet"),
           }, "no export to object storage in this engine as run here (self-managed); use volume"),
    Method("qbc", "a Lakeflow Connect query-based pipeline through a UC connection, each table read once "
           "(SCD type 1, no cursor)", "lfc_change_source.qbc", {
               e: Cell("tested", "a pipeline through the engine's own connection type",
                       f"{_RUN}, {_VM}")
               for e in ("postgres", "mysql", "sqlserver", "oracle")} | {
               "cockroachdb": Cell("tested", "Lakeflow Connect's PostgreSQL query-based connector through a POSTGRESQL "
                                   "connection (CockroachDB speaks PostgreSQL's protocol): order_line and stock, the "
                                   "big tables, its flows COMPLETED; silver equal to the source", _ROUTES)}, _NO_QBC),
    Method("jdbc", "Spark's jdbc read (SELECT *) through a UC connection of TYPE JDBC, in a serverless job "
           "(intake.jdbc)", "lfc_change_source.jdbc_job", {
               "db2": Cell("tested", "the JCC driver", _RUN),
               "informix": Cell("built", "the Informix JDBC driver"),
               "postgres": Cell("tested", "the PostgreSQL driver (sslmode=prefer on a server with no TLS listener); "
                                "its LSN can be read before it (intake.POSITION_NOW), the rounds take qbc's positions", _RUN),
               "mysql": Cell("tested", "the MySQL driver, TLS required", _RUN),
               "sqlserver": Cell("tested", "the SQL Server driver, encrypted, the server's certificate trusted", _RUN),
               "oracle": Cell("tested", "the Oracle thin driver through the PDB's service, as LogMiner's common user, "
                              "Oracle Net encryption required", _RUN),
               **{e: Cell("to_build", "the PostgreSQL driver speaks its protocol; no driver entry for it "
                          "(lfc_source_contract.jdbc.MAVEN)") for e in ("cockroachdb", "yugabytedb")}}),
    Method("remote_query", "CREATE TABLE AS SELECT from remote_query through a UC connection, on the SQL warehouse",
           "lfc_change_source.intake.remote_query", {
               "cockroachdb": Cell("tested", "a POSTGRESQL connection (CockroachDB started --insecure), read after "
                                   "round 1 (intake.remote_query); silver's current state equals the source, and SCD2 "
                                   "history keeps each key's version at T from the events' before images (include.diff: "
                                   "the replay limit, module doc); federation types an unbounded "
                                   "NUMERIC as DECIMAL(38,18), so more than 20 integer digits don't fit", _VM,
                                   exact="no: Spark wraps the query (SELECT * FROM (<query>) ...), CockroachDB takes AS "
                                         "OF SYSTEM TIME only on a top-level statement, and remote_query refuses "
                                         "prepareQuery; use volume or object_store",
                                   exact_status="no"),
               "yugabytedb": Cell("tested", "a POSTGRESQL connection (port 5433, TLS), read after round 1 "
                                  "(intake.remote_query); silver's current state equals the source, and SCD2 history "
                                  "keeps each key's version at T from the events' before images (every table REPLICA "
                                  "IDENTITY FULL)", _VM),
               "postgres": Cell("tested", "a POSTGRESQL connection, read after round 1 (intake.remote_query); "
                                "silver's current state equals the source, and SCD2 history keeps each key's version "
                                "at T from the events' before images (every table REPLICA IDENTITY FULL)", _VM),
               "mysql": Cell("tested", "a MYSQL connection, read after round 1 (intake.remote_query); silver's "
                             "current state equals the source, and SCD2 history keeps each key's version at T from "
                             "the binlog's full row images", _VM),
               "sqlserver": Cell("tested", "a SQLSERVER connection (as sa), read after round 1 (intake.remote_query); "
                                 "silver's current state equals the source, and SCD2 history keeps each key's version "
                                 "at T from CDC's update and delete rows (an unchanged VARCHAR(MAX) column of an update "
                                 "the row after's: Debezium sends it as unavailable)", _VM),
               "oracle": Cell("tested", "an ORACLE connection on the PDB as LogMiner's common user, read after round 1 "
                              "(intake.remote_query, service_name); silver's current state equals the source, and "
                              "SCD2 history keeps each key's version at T from the events' before images (every "
                              "column logged); strings as VARCHAR2 (LogMiner sends no CLOB value)", _VM,
                              exact=f"SELECT ... {_SCN}", exact_status="to_build"),
           }, _NO_FED),
    Method("transport", "the transport's own snapshot: a gateway's, in its staging (intake.gateway)",
           "lfc_change_source.intake.gateway", {
               **{e: Cell("tested", "a Lakeflow Connect gateway's snapshot, after its cursor",
                          "a gateway n:1 run (internal notes)") for e in ("postgres", "mysql", "oracle")},
               "sqlserver": Cell("tested", "a Lakeflow Connect gateway's snapshot, after its cursor; observed at READ "
                                 "COMMITTED (transaction_isolation_level 2 in sys.dm_exec_requests during a "
                                 "snapshot on the primary)",
                                 "a gateway n:1 run (internal notes)")},
           "no gateway for this engine; Debezium's own snapshot is off (snapshot.mode=no_data)"),
)}


def cell(method: str, engine: str) -> Cell:
    m = METHODS.get(method)
    if m is None:
        raise ValueError(f"snapshot: {method!r}, one of {', '.join(METHODS)}")
    return m.engines.get(engine) or Cell("no", note=m.missing or "not this engine")


def export(method: str, engine: str) -> str:
    """What the method's files are for the engine (one of EXPORTS: parquet, csv, ...); "" for a query or none known."""
    m = METHODS.get(method)
    c = m.engines.get(engine) if m else None
    return c.export if c else ""


def check(method: str, engine: str) -> str:
    """Why `method` can't take `engine`'s snapshot ("" when it can: its replay or its exact read tested or built)."""
    c = cell(method, engine)
    if read(method, engine):
        return ""
    return f"{method}: {engine}: " + (c.note if c.status == "no" else f"not built yet ({c.note})")


def read(method: str, engine: str) -> str:
    """How `method` reads `engine` today: "replay" where that's built, else "exact" where only that is, else ""."""
    c = cell(method, engine)
    ok = ("tested", "built")
    return "replay" if c.status in ok else "exact" if c.exact and c.exact_status in ok else ""


PREFER = ("qbc", "jdbc", "volume")   # an engine's default: the first of these it takes (no file leaves the source first)


def default(engine: str) -> str:
    """The method a run takes for `engine` when none is chosen; qbc when the engine isn't known."""
    return next((m for m in PREFER if not check(m, engine)), "volume") if engine else "qbc"


# a small table's: no job or pipeline to start (remote_query, on the warehouse), else Spark's read in a job
SMALL_PREFER = ("remote_query", "jdbc")


def small_default(engine: str) -> str:
    """The method for a small table of `engine` (routing's snapshot_small "auto"): the first of SMALL_PREFER it takes,
    else its default; remote_query when the engine isn't known."""
    return next((m for m in SMALL_PREFER if not check(m, engine)), default(engine)) if engine else SMALL_PREFER[0]


def engines(method: str, status: tuple = ("tested", "built")) -> tuple:
    return tuple(e for e in ENGINES if cell(method, e).status in status)


_MARK = {"tested": "✅", "built": "◐", "to_build": "○", "no": "—"}
_HEAD = "| Method | " + " | ".join(ENGINES) + " |\n|---|" + "---|" * len(ENGINES)


def design() -> str:
    """What each method can do on each engine (the design: what's possible, whatever is built), as markdown: replay,
    or replay and an exact read, or no; then how each engine is read, the exact reads' costs and the refusals."""
    mark = lambda c: "—" if c.status == "no" else "replay, exact" if c.exact and c.exact_status != "no" else "replay"
    rows = [f"| `{n}` | " + " | ".join(mark(cell(n, e)) for e in ENGINES) + " |" for n in METHODS]
    notes = []
    for n, m in METHODS.items():
        notes.append(f"- `{n}`: {m.how}.")
        notes += [f"  - {e}: {c.note}" for e, c in m.engines.items()]
        notes += [f"  - {e}, exact: {c.exact}" for e, c in m.engines.items() if c.exact]
        if len(m.engines) < len(ENGINES):
            notes.append(f"  - {', '.join(e for e in ENGINES if e not in m.engines)}: {m.missing}")
    return "\n".join([_HEAD, *rows, "", *notes])


def audit() -> str:
    """What has run (the audit): each cell's replay read, then its exact read, by status; then where each tested one
    ran."""
    mark = lambda c: _MARK[c.status] + (f" (exact {_MARK[c.exact_status]})" if c.exact else "")
    rows = [f"| `{n}` | " + " | ".join(mark(cell(n, e)) for e in ENGINES) + " |" for n in METHODS]
    legend = ("✅ tested · ◐ built, not run · ○ to build · — not possible ([design](design-no-full-refresh.md)); "
              "(exact …): the opt-in read as of T")
    ran = [f"- `{n}` {e}: {c.ran}" for n, m in METHODS.items() for e, c in m.engines.items() if c.ran]
    ran += [f"- `{n}` {e}, exact: {c.exact_ran}" for n, m in METHODS.items() for e, c in m.engines.items()
            if c.exact_ran]
    return "\n".join([_HEAD, *rows, "", legend, "", *ran])


def table() -> str:
    """Both, one after the other."""
    return design() + "\n\n" + audit()


# the generated parts of the docs: between <!-- snapshot:<part> --> and <!-- /snapshot:<part> -->
DOCS = {"design": ("docs/design-no-full-refresh.md", design), "audit": ("docs/design-audit.md", audit)}


def render(text: str, part: str) -> str:
    """text with its <part> block replaced by the registry's (ValueError: no block)."""
    a, b = f"<!-- snapshot:{part} -->", f"<!-- /snapshot:{part} -->"
    if a not in text or b not in text:
        raise ValueError(f"snapshot: no {a} ... {b} block")
    head, rest = text.split(a, 1)
    return f"{head}{a}\n{DOCS[part][1]()}\n{b}{rest.split(b, 1)[1]}"


def main(argv=None) -> int:
    """python -m lfc_change_source.snapshot <repo root> [--check]: write the docs' generated tables (--check: say
    which are stale, exit 1)."""
    import argparse
    import os
    ap = argparse.ArgumentParser(prog="lfc_change_source.snapshot")
    ap.add_argument("root")
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args(argv)
    stale = []
    for part, (rel, _) in DOCS.items():
        path = os.path.join(a.root, rel)
        with open(path) as f:
            old = f.read()
        new = render(old, part)
        if new != old:
            stale.append(rel)
            if not a.check:
                with open(path, "w") as f:
                    f.write(new)
    print(("stale: " if a.check else "written: ") + (", ".join(stale) or "none"))
    return 1 if a.check and stale else 0


if __name__ == "__main__":
    raise SystemExit(main())
