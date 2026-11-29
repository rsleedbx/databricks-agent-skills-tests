"""lfc_meta_ads: what the Meta Ads scripts share. A script beside it imports it; a notebook puts this folder on sys.path.

    api = connect("my-profile")                  # the laptop's profile; connect() in a workspace (its own login)
    sql = Sql(api)                               # SQL on the first running serverless warehouse (or warehouse="<id>")
    sql.rows("SELECT 1")                         # [["1"]]: text cells, "" for NULL
    link(api, "pipeline", "/pipelines/<id>")     # "pipeline: <host>/pipelines/<id>" on stdout
    run_main(__doc__, body, argv, api)           # a script's main: no arguments prints the usage; Fail -> its code

Databricks calls are lfc_rest.Rest's (REST paths and JSON). GETs are retried on connection failures here, as the
shell scripts' dbx did; a create, a run or a delete is not, since a retry could repeat it.
"""
from __future__ import annotations

import argparse
import calendar
import math
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for _skill in ("lfc-rest", "lfc-change-source", "lfc-pipeline-watch"):   # appended: an installed package wins
    _path = os.path.join(HERE, "..", "..", _skill, "scripts")
    if _path not in sys.path:
        sys.path.append(_path)

from lfc_change_source import jobs  # noqa: F401  (the job calls, re-exported for the scripts)
from lfc_change_source import pipeline as pl  # noqa: F401  (the pipeline calls, re-exported)
from lfc_change_source.engine import Warehouse
from lfc_rest import Rest, not_found, uc  # noqa: F401  (re-exported for the scripts)
from lfc_watch.core import (
    events,  # noqa: F401  (the pipeline's events back to a time, newest first)
)

TERMINAL = ("COMPLETED", "FAILED", "CANCELED")
CONNECTION_FAILURE = re.compile(r"connection (reset|refused)|timed? ?out|EOF|TLS handshake|no such host|503|502", re.IGNORECASE)
ERROR_CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")   # [META_ADS_RATE_LIMIT_EXCEEDED] in a message
TIMESTAMP = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?Z?$")


class Fail(Exception):
    """A failure: its message goes to stderr, the exit code is returned, and `usage` (a bad command line) to stdout."""

    def __init__(self, message: str, code: int = 1, usage: str = ""):
        super().__init__(message)
        self.code, self.usage = code, usage


class SqlError(Fail):
    """A SQL statement that failed (its error class and message)."""


class Parser(argparse.ArgumentParser):
    """The command line of a script: a bad one raises Fail with the usage, not SystemExit. --profile is the laptop's
    CLI profile (PROFILE does the same); none in a workspace."""

    def __init__(self, doc: str, prog: str):
        super().__init__(prog=prog, add_help=False, allow_abbrev=False)
        self.doc = doc
        self.add_argument("--profile", default=os.environ.get("PROFILE", ""),
                          help="the CLI profile on a laptop (PROFILE does the same); none in a workspace")

    def error(self, message):
        raise Fail(message, 2, self.doc)


def parser(doc: str, prog: str) -> Parser:
    return Parser(doc, prog)


def run_main(doc: str, body, argv=None, api=None) -> int:
    """A script's main: body(argv, api) -> exit code. No arguments print the usage (the docstring) and exit 2; a Fail
    prints its message on stderr (and a usage on stdout) and its code is returned."""
    argv = sys.argv[1:] if argv is None else list(argv)
    if not argv:
        print(doc.rstrip())
        return 2
    try:
        return body(argv, api) or 0
    except Fail as e:
        if str(e):
            print(str(e), file=sys.stderr)
        if e.usage:
            print(e.usage.rstrip())
        return e.code


def _retry(call):
    """call(), again on a connection failure (a reset, a refused or timed-out connection, TLS, 502, 503): 4 tries, 5 s
    more each time."""
    for attempt in range(1, 5):
        try:
            return call()
        except Exception as e:
            if attempt == 4 or not (isinstance(e, OSError) or CONNECTION_FAILURE.search(str(e))):
                raise
            time.sleep(attempt * 5)


def connect(profile: str = "") -> Rest:
    """The workspace's REST API: the laptop profile, or (none) the environment's own login in a workspace."""
    api = Rest.connect(profile) if profile else Rest.connect()
    base = api._do   # the SDK's call (lfc_rest keeps it private); the GETs are retried here
    return Rest(lambda m, p, q, b, **kw: _retry(lambda: base(m, p, q, b, **kw)) if m == "GET"
                else base(m, p, q, b, **kw), api.name, api.host)


class Sql:
    """SQL on a SQL warehouse: the given one, else the first running serverless one (picked on first use). rows() gives
    the result's text cells ("" for NULL); a failed statement raises SqlError with its error class and message."""

    def __init__(self, api, warehouse: str = ""):
        self.api, self.given, self._wh = api, warehouse, None

    def rows(self, statement: str) -> list:
        if self._wh is None:
            try:
                self._wh = (Warehouse(self.given, self.api, poll_s=1.0) if self.given
                            else Warehouse.pick(self.api, poll_s=1.0))
            except RuntimeError as e:
                raise Fail(f"{e}; pass --warehouse", 2) from None
        try:
            found = self._wh.sql(statement).collect()
        except RuntimeError as e:
            raise SqlError(f"SQL FAILED: {str(e)[:400]}") from None
        return [["" if v is None else str(v) for v in row] for row in found]


def link(api, what: str, path: str) -> None:
    print(f"{what}: {api.host}{path}")


def ident(name: str) -> str:
    """A Unity Catalog name (or catalog.schema.table) as SQL identifiers: plain names only."""
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
        raise Fail(f"not a plain name: {name}", 2)
    return "`" + "`.`".join(name.split(".")) + "`"


def uuid_arg(text: str) -> str:
    if not re.fullmatch(r"[0-9a-f-]{36}", text or ""):
        raise Fail(f"not a UUID: {text}", 2)
    return text


def epoch(ts) -> float:
    """An API timestamp (ISO text such as 2026-11-20T10:00:00.123Z, or a number of ms) as seconds since the epoch;
    0 for none."""
    if ts is None or ts == "":
        return 0.0
    if isinstance(ts, (int, float)):
        return float(ts) / 1000
    m = TIMESTAMP.match(str(ts))
    if not m:
        raise Fail(f"not a timestamp: {ts}")
    return calendar.timegm(time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S")) + float(m.group(2) or 0)


def number(x) -> float:
    """A cell or field as a number; 0 when it isn't one (jq's tonumber? // 0)."""
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def jq_round(x: float) -> float:
    """jq's round: half away from zero."""
    return math.floor(x + 0.5) if x >= 0 else -math.floor(-x + 0.5)


def jqnum(x: float) -> str:
    """A number as jq prints it: 12 for 12.0, 12.5 for 12.5 (the shortest form that reads back)."""
    s = repr(float(x))
    return s.removesuffix(".0")
