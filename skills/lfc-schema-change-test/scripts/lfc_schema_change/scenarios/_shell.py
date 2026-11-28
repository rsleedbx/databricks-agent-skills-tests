"""Helpers the shell scenario ports share: the small idioms of lib.sh and of the shell scripts (their output handling,
the source SQL whose outcome the shell didn't check). Not a scenario: the name starts with _, so the entry point
doesn't list it."""
from __future__ import annotations

import re


def force_mode(r, mode: str) -> None:
    """A script fixes its MODE (the shell set it before sourcing lib.sh): the mode, the wait and the staging schema as
    Run's set-up derives them from the mode."""
    r.mode = mode
    r.wait = 0 if mode == "integrated" else int(r.e.get("GATEWAY_WAIT") or 90)
    r.staging = f"{r.schema}_stg" if mode == "standard" else ""


def output_of(e: Exception) -> str:
    """A failed source command's output (its stderr, as the shell saw it)."""
    return getattr(e, "err", "") or str(e)


def quiet(r, sql: str, database: str | None = None) -> None:
    """Source SQL whose outcome the shell didn't check (its output went to /dev/null): a failure is logged, and the
    run goes on."""
    try:
        if database is None:
            r.db.sql(sql)
        else:
            r.src(sql, database)
    except Exception as e:  # noqa: BLE001
        r.log(f"source SQL failed, the run goes on: {output_of(e)[:200]}")


def ask(r, sql: str, database: str | None = None) -> str:
    """Source SQL's output; "" when it failed (the shell's $(... 2>/dev/null))."""
    try:
        return r.db.sql(sql) if database is None else r.src(sql, database)
    except Exception:  # noqa: BLE001
        return ""


def num(text) -> int:
    """A count or a version read from a query: 0 when it isn't a whole number (the shell's ${x:-0} and -gt tests)."""
    s = str(text or "").strip()
    return int(s) if re.fullmatch(r"-?\d+", s) else 0


def cells(text: str) -> str:
    """The shell's tr '\\t' ' '."""
    return (text or "").replace("\t", " ")


def flat(text: str, n: int = 200) -> str:
    """Rows as the shell's tr '\\t\\n' ': ' left them (a tab is ':', every line ends with a space), cut to n."""
    return "".join(ln.replace("\t", ":") + " " for ln in (text or "").splitlines())[:n]


def cut_f(text: str, n: int) -> str:
    """The shell's cut -f<n> of each line (a line without a tab is kept whole)."""
    out = []
    for ln in (text or "").splitlines():
        parts = ln.split("\t")
        out.append(ln if len(parts) == 1 else (parts[n - 1] if len(parts) >= n else ""))
    return "\n".join(out)


def errs_text(errs) -> str:
    """Error classes as the shell printed them (space-separated); "none" when there are none."""
    return " ".join(errs) or "none"


def err_note(r, table: str) -> str:
    """'errors: ...' for the table's flows in the last update, and the first message when there is one (the shell's
    "errors: ${E:-none}" with "; <first message>" after it)."""
    e = r.errs_for(table)
    msgs = r.msgs_for(table) if e else []
    return f"errors: {errs_text(e)}" + (f"; {msgs[0]}" if msgs else "")


def grep1(text: str, pattern: str, n: int = 160) -> str:
    """The first line of text that matches pattern (grep -m1), cut to n."""
    return next((ln for ln in (text or "").splitlines() if re.search(pattern, ln)), "")[:n]


def head1(text: str, n: int = 160) -> str:
    """The first line of text (head -1 | cut -c1-n)."""
    return ((text or "").splitlines() or [""])[0][:n]
