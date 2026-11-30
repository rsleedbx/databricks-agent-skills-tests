"""snapshot: every snapshot method, the engines each serves, and the position it gives, in one registry. A run picks
a method by name (--snap); an engine a method can't serve is refused with the reason, before anything is made.

Whatever the method, a snapshot ends as the contract (docs/design-no-full-refresh.md): a Delta table with the source's
column names and types, and its position. So silver's rules don't depend on the method:
- exact: the snapshot is the source as of a position T it reads with it; the log's changes after T apply.
- replay: the change capture is running before the snapshot starts (a change of its own landed in the log, or a
  position read before the export), and the source may change while it's read. The log's changes from that start
  replay over the snapshot, and each key's last change wins: the log carries whole rows, so a change the snapshot
  already holds replays to the same row, and one it missed is applied. A table with no key can't tell a replay from a
  new row: it needs no writes while its snapshot is read.

    from lfc_change_source import snapshot
    snapshot.check("qbc", "db2")         # "qbc: db2: no query-based connector ..." ("" when it serves it)
    snapshot.default("db2")              # "jdbc": the first of PREFER the engine takes
    snapshot.METHODS["files"].engines["mysql"].position   # "exact"
    print(snapshot.table())              # the methods by engine, as markdown

status: tested (a recorded run, `ran` names the entry point), built (code there, not run on this engine), to_build
(possible, the code isn't there yet) or no (refused: `note` says why and what to use).
"""
from __future__ import annotations

from dataclasses import dataclass, field

ENGINES = ("cockroachdb", "yugabytedb", "postgres", "mysql", "sqlserver", "oracle", "db2", "informix")
STATUS = ("tested", "built", "to_build", "no")
POSITIONS = ("exact", "replay")


@dataclass(frozen=True)
class Cell:
    status: str
    position: str = ""   # one of POSITIONS ("" when refused)
    note: str = ""       # how it reads (or why it can't)
    ran: str = ""        # tested: where (an entry point)


@dataclass(frozen=True)
class Method:
    name: str
    how: str
    module: str                       # where its code is
    engines: dict = field(default_factory=dict)   # {engine: Cell}; an engine left out is refused with `missing`
    missing: str = ""


_NO_QBC = "no query-based connector (Lakeflow Connect's: SQL Server, MySQL, Oracle, PostgreSQL); use jdbc"
_NO_FED = "no Unity Catalog connection type remote_query reads (POSTGRESQL, SQLSERVER, MYSQL, ORACLE); use jdbc"
_SHELL, _VM, _RUN = "debezium-zerobus.sh", "zerobus_debezium.vm", "zerobus_debezium.run"

METHODS = {m.name: m for m in (
    Method("files", "the source exports its tables to files, uploaded to a Volume, copied once into Delta "
           "(intake.files)", "lfc_change_source.intake.files", {
               "cockroachdb": Cell("tested", "exact", "EXPORT INTO PARQUET ... AS OF SYSTEM TIME T", f"{_SHELL}, {_VM}"),
               "yugabytedb": Cell("tested", "exact", "COPY ... CSV under yb_read_time T", _SHELL),
               "postgres": Cell("tested", "replay", "COPY ... CSV at the slot's LSN", _SHELL),
               "mysql": Cell("tested", "exact", "START TRANSACTION WITH CONSISTENT SNAPSHOT at the binlog position, "
                             "SELECT ... INTO OUTFILE", _SHELL),
               "sqlserver": Cell("tested", "replay", "export.py (mssql-python) at the log's last LSN", _SHELL),
               "oracle": Cell("tested", "replay", "export.py (python-oracledb) at the SCN", _SHELL),
               "db2": Cell("tested", "replay", "export.py (ibm-db) at the ASN capture's synch point", _SHELL),
               "informix": Cell("tested", "replay", "export.py (informix driver); the shell starts Debezium after it (T is "
                                "0), so no writes during the export until the capture starts first",
                                _SHELL)}),
    Method("qbc", "a Lakeflow Connect query-based pipeline through a UC connection, each table read once "
           "(SCD type 1, no cursor)", "lfc_change_source.qbc", {
               e: Cell("tested", "replay", "a pipeline through the engine's own connection type",
                       f"{_RUN}" + (f", {_SHELL}" if e == "postgres" else ""))
               for e in ("postgres", "mysql", "sqlserver", "oracle")}, _NO_QBC),
    Method("jdbc", "Spark's jdbc read (SELECT *) through a UC connection of TYPE JDBC, in a serverless job "
           "(intake.jdbc)", "lfc_change_source.jdbc_job", {
               "db2": Cell("tested", "replay", "the JCC driver", _RUN),
               "informix": Cell("built", "replay", "the Informix JDBC driver"),
               "postgres": Cell("built", "replay", "the PostgreSQL driver (LSN read before it: intake.POSITION_NOW)"),
               **{e: Cell("built", "replay", "the engine's driver") for e in ("mysql", "sqlserver", "oracle")},
               **{e: Cell("to_build", "replay", "the PostgreSQL driver speaks its protocol; no driver entry for it "
                          "(lfc_source_contract.jdbc.MAVEN)") for e in ("cockroachdb", "yugabytedb")}}),
    Method("remote_query", "CREATE TABLE AS SELECT from remote_query through a UC connection, on the SQL warehouse",
           "lfc_change_source.remote_query", {
               "cockroachdb": Cell("to_build", "exact", "a POSTGRESQL connection; SELECT ... AS OF SYSTEM TIME T"),
               "yugabytedb": Cell("to_build", "replay", "a POSTGRESQL connection (yb_read_time is a session "
                                  "setting remote_query can't set)"),
               "postgres": Cell("to_build", "replay", "a POSTGRESQL connection"),
               "mysql": Cell("to_build", "replay", "a MYSQL connection"),
               "sqlserver": Cell("to_build", "replay", "a SQLSERVER connection"),
               "oracle": Cell("to_build", "exact", "an ORACLE connection; SELECT ... AS OF SCN T"),
           }, _NO_FED),
    Method("transport", "the transport's own snapshot: a gateway's, in its staging (intake.gateway)",
           "lfc_change_source.intake.gateway", {
               e: Cell("tested", "exact", "a Lakeflow Connect gateway's snapshot, at its cursor",
                       "a gateway n:1 run (internal notes)") for e in ("postgres", "mysql", "sqlserver", "oracle")},
           "no gateway for this engine; Debezium's own snapshot is off (snapshot.mode=no_data)"),
)}


def cell(method: str, engine: str) -> Cell:
    m = METHODS.get(method)
    if m is None:
        raise ValueError(f"snapshot: {method!r}, one of {', '.join(METHODS)}")
    return m.engines.get(engine) or Cell("no", note=m.missing or "not this engine")


def check(method: str, engine: str) -> str:
    """Why `method` can't take `engine`'s snapshot ("" when it can: tested or built)."""
    c = cell(method, engine)
    if c.status in ("tested", "built"):
        return ""
    return f"{method}: {engine}: " + (c.note if c.status == "no" else f"not built yet ({c.note})")


PREFER = ("qbc", "jdbc", "files")   # an engine's default: the first of these it takes (no file leaves the source first)


def default(engine: str) -> str:
    """The method a run takes for `engine` when none is chosen; qbc when the engine isn't known."""
    return next((m for m in PREFER if not check(m, engine)), "files") if engine else "qbc"


def engines(method: str, status: tuple = ("tested", "built")) -> tuple:
    return tuple(e for e in ENGINES if cell(method, e).status in status)


_MARK = {"tested": "✅", "built": "◐", "to_build": "○", "no": "—"}


def table() -> str:
    """The methods by engine, as markdown: each cell its status mark and position, then each refusal's reason."""
    head = "| Method | " + " | ".join(ENGINES) + " |\n|---|" + "---|" * len(ENGINES)
    rows = [f"| `{n}` | " + " | ".join(f"{_MARK[c.status]} {c.position}".strip()
                                         for c in (cell(n, e) for e in ENGINES)) + " |" for n in METHODS]
    legend = "✅ tested · ◐ built, not run · ○ to build · — no"
    notes = [f"- `{n}` {e}: {c.note}" + (f" ({c.ran})" if c.ran else "")
             for n in METHODS for e in ENGINES for c in [cell(n, e)]]
    return "\n".join([head, *rows, "", legend, "", *notes])
