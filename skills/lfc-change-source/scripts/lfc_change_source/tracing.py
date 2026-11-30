"""tracing: optional MLflow spans (the mlflow-tracing package) around a run's steps and its slow warehouse statements,
kept in a workspace experiment after the run's objects are gone. Off until start(); without the package, start()
raises and the rest stay no-ops, so code that calls them needs nothing installed.

Sized for thousands of tables: a trace a round (root()), its session path naming the run and the round; a batch of
statements run at once (batch(): one a table) is one span with its count, times and slowest statements; another
statement gets a span only when it takes SLOW_S or more, its SQL cut to SQL_CHARS (its statement id finds the rest in
query history).

    from lfc_change_source import tracing
    tracing.start("my-profile", "/Users/me@example.com/my-runs", ["cockroachdb", "run-1"], ["engine", "run", "round"])
    with tracing.root("round-2", session=["round-2"]):     # one trace, session [cockroachdb, run-1, round-2]
        with tracing.span("silver", source=1):
            with tracing.batch("merges", tables=n):        # the statements inside: one span for all
                pool.map(tracing.child(run_one), stmts)  # a thread's spans and statements under the caller's
"""
from __future__ import annotations

import contextlib
import contextvars
import json
import time

SLOW_S = 1.0      # a statement outside a batch gets its own span from this long
SQL_CHARS = 300   # of a statement's SQL kept on its span
SLOWEST = 5       # a batch's slowest statements named on its span

_on = False
_session: list = []
_batch: contextvars.ContextVar = contextvars.ContextVar("lfc_tracing_batch", default=None)


def start(profile: str | None, experiment: str, session: list | None = None, levels: list | None = None) -> str:
    """Spans on, into `experiment` (made if missing) of the profile's workspace; session: the session path's outer
    levels (each root() adds its own), levels: every level's name, set on the experiment so its traces group by them.
    The experiment's id."""
    global _on, _session
    import mlflow
    mlflow.set_tracking_uri(f"databricks://{profile}" if profile else "databricks")
    exp = mlflow.set_experiment(experiment)
    if levels:
        from mlflow.tracing.utils.session_hierarchy import set_session_hierarchy
        set_session_hierarchy(levels, exp.experiment_id)
    _on, _session = True, list(session or [])
    return exp.experiment_id


def _active():
    import mlflow
    return mlflow.get_current_active_span()


def root(name: str, session: list | None = None, **attrs):
    """A trace of its own (sent when it ends), its session path start()'s levels and then `session`."""
    if not _on:
        return contextlib.nullcontext()
    return _root(name, list(session or []), attrs)


@contextlib.contextmanager
def _root(name: str, tail: list, attrs: dict):
    import mlflow
    with mlflow.start_span(name, attributes=_clean(attrs)) as s:
        if _session or tail:
            mlflow.update_current_trace(session_id=_session + tail)
        yield s


def _clean(attrs: dict) -> dict | None:
    return {k: v for k, v in attrs.items() if v is not None} or None


def span(name: str, span_type: str = "UNKNOWN", **attrs):
    """A child of the current span; a no-op when tracing is off or no trace is open (no trace of its own)."""
    if not _on or _active() is None:
        return contextlib.nullcontext()
    import mlflow
    return mlflow.start_span(name, span_type=span_type, attributes=_clean(attrs))


def note(**attrs) -> None:
    """Attributes on the current span, if any."""
    if _on:
        s = _active()
        if s is not None:
            s.set_attributes(_clean(attrs) or {})


@contextlib.contextmanager
def batch(name: str, **attrs):
    """One span for the statements run inside it (in threads too, through child()): how many, their seconds in all
    and at most, and the slowest SLOWEST, never a span each."""
    if not _on or _active() is None:
        yield
        return
    import mlflow
    got: list = []
    tok = _batch.set(got)
    try:
        with mlflow.start_span(name, attributes=_clean(attrs)) as s:
            try:
                yield
            finally:
                secs = [g[1] for g in got]
                top = sorted(got, key=lambda g: -g[1])[:SLOWEST]
                s.set_attributes({"statements": len(got), "seconds": round(sum(secs), 2),
                                  "max_s": round(max(secs), 2) if secs else 0.0, "failed": sum(1 for g in got if g[3]),
                                  "slowest": json.dumps([{"s": round(g[1], 2), "id": g[2], "sql": g[0]} for g in top])})
    finally:
        _batch.reset(tok)


def statement(sql: str, run):
    """run() (a statement on the warehouse; returns a result with statement_id): in a batch, counted on its span; else
    a span of its own when it took SLOW_S or more, or failed."""
    if not _on:
        return run()
    t0, err, r = time.time_ns(), None, None
    try:
        r = run()
        return r
    except BaseException as x:
        err = x
        raise
    finally:
        t1 = time.time_ns()
        el, sid = (t1 - t0) / 1e9, getattr(r, "statement_id", None)
        got = _batch.get()
        if got is not None:
            got.append((sql[:120], el, sid, err is not None))
        elif el >= SLOW_S or err is not None:
            parent = _active()
            if parent is not None:
                import mlflow
                s = mlflow.start_span_no_context("sql", span_type="RETRIEVER", parent_span=parent, start_time_ns=t0,
                                                 attributes=_clean({"sql": sql[:SQL_CHARS], "statement_id": sid,
                                                                    "error": str(err)[:300] if err else None}))
                s.end(status="ERROR" if err else "OK", end_time_ns=t1)


def child(fn):
    """fn to run in another thread under the caller's current span and batch: the caller's context, copied a call."""
    ctx = contextvars.copy_context()
    return lambda *a, **kw: ctx.copy().run(fn, *a, **kw)


def trace_url(host: str, experiment_id: str) -> str:
    return f"{host.rstrip('/')}/ml/experiments/{experiment_id}/traces"


def traced(name=None):
    """A decorator: each call a span, named `name` (a str, or a function of the call's arguments giving one), else
    the function's name."""
    import functools

    def wrap(fn):
        @functools.wraps(fn)
        def call(*a, **kw):
            if not _on:
                return fn(*a, **kw)
            n = name(*a, **kw) if callable(name) else name or fn.__name__
            with span(str(n)):
                return fn(*a, **kw)
        return call
    return wrap
