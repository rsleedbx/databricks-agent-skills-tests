"""tracing: optional MLflow spans (the mlflow-tracing package) around a run's steps and every warehouse statement,
kept in a workspace experiment after the run's objects are gone. Off until start(); without the package, start()
raises and span() stays a no-op, so code that calls span() needs nothing installed.

    from lfc_change_source import tracing
    url = tracing.start("my-profile", "/Users/me@example.com/my-runs", ["cockroachdb", "run-1"], ["engine", "run"])
    with tracing.root("vm-run"):
        with tracing.span("silver", source=1):
            ...                                    # Warehouse.sql: a span a statement, with its statement id
        pool.submit(tracing.child(fn))             # a thread's spans under the caller's span
"""
from __future__ import annotations

import contextlib
import contextvars

_on = False
_session: list | None = None


def start(profile: str | None, experiment: str, session: list | None = None, levels: list | None = None) -> str:
    """Spans on, into `experiment` (made if missing) of the profile's workspace; session: the trace's session path
    (outermost first), levels: their names, set on the experiment so its traces group by them. The experiment's id."""
    global _on, _session
    import mlflow
    mlflow.set_tracking_uri(f"databricks://{profile}" if profile else "databricks")
    exp = mlflow.set_experiment(experiment)
    if levels:
        from mlflow.tracing.utils.session_hierarchy import set_session_hierarchy
        set_session_hierarchy(levels, exp.experiment_id)
    _on, _session = True, session
    return exp.experiment_id


def root(name: str, **attrs):
    """The trace's top span (its session set): every span() inside it is its child."""
    if not _on:
        return contextlib.nullcontext()
    return _root(name, attrs)


@contextlib.contextmanager
def _root(name: str, attrs: dict):
    import mlflow
    with mlflow.start_span(name, attributes=attrs or None) as s:
        if _session:
            mlflow.update_current_trace(session_id=_session)
        yield s


def span(name: str, span_type: str = "UNKNOWN", **attrs):
    """A child of the current span; none (a no-op) when tracing is off or no trace is open (a statement outside the
    run's root makes no trace of its own)."""
    if not _on:
        return contextlib.nullcontext()
    import mlflow
    if mlflow.get_current_active_span() is None:
        return contextlib.nullcontext()
    return mlflow.start_span(name, span_type=span_type, attributes={k: v for k, v in attrs.items() if v is not None})


def note(**attrs) -> None:
    """Attributes on the current span (a statement's id once it's known), if any."""
    if _on:
        import mlflow
        s = mlflow.get_current_active_span()
        if s is not None:
            s.set_attributes({k: v for k, v in attrs.items() if v is not None})


def child(fn):
    """fn to run in another thread under the caller's current span: the caller's context, copied for each call."""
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
