"""workspace_api.py: read the Databricks REST API, the JSON back as the API returns it, for pipeline-diagram.py and
medallion.py.

Through lfc_rest.Rest (the Python SDK): in a notebook (and Genie Code) the notebook's own login, on a laptop the CLI
profile given. Every GET goes through get() below, so a refusal or a bad login is one ApiError; the pipeline and its
events are read by their owners (lfc_change_source.pipeline, lfc_watch.core) on a Rest made of that get().
"""
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))


def _siblings():
    """lfc_rest and the owners, imported at the first API call (a run from saved JSON needs none of them): installed,
    else beside this skill in a checkout. Missing is an ImportError that stops the run (not an ApiError, which
    the callers draw as an unreadable part)."""
    for sib in ("lfc-rest", "lfc-change-source", "lfc-pipeline-watch"):
        p = os.path.join(_HERE, "..", "..", sib, "scripts")
        if p not in sys.path:
            sys.path.append(p)
    try:
        from lfc_change_source import pipeline
        from lfc_rest import Rest, uc
        from lfc_watch import core
    except ImportError as e:
        raise ImportError(f"{e.name or e}: install the lfc-rest, lfc-change-source and lfc-pipeline-watch skills") from e
    return Rest, pipeline, core, uc


class ApiError(Exception):
    """A request the workspace refused or couldn't answer; str() is its first line."""


_clients = {}


def _first_line(e, default):
    return (str(e).strip().splitlines() or [default])[0]


def _rest(profile):
    """The signed-in Rest for profile (cached); no SDK, a bad profile or no login is an ApiError."""
    if profile not in _clients:
        Rest = _siblings()[0]
        try:
            _clients[profile] = Rest.connect(profile)
        except ImportError as e:
            raise ApiError("no databricks-sdk: pip install databricks-sdk") from e
        except Exception as e:                              # the SDK resolves the login here (ValueError)
            raise ApiError(_first_line(e, "no Databricks login")) from e
    return _clients[profile]


def get(path, profile=None, query=None):
    """GET path (with query, a dict) and return the decoded JSON ({} for an empty body)."""
    api = _rest(profile)
    try:
        return api.get(path, **(query or {})) or {}
    except Exception as e:                                  # the SDK's DatabricksError and its subclasses
        raise ApiError(_first_line(e, f"GET {path} failed")) from e


def via(profile=None):
    """A Rest whose GETs are get()'s (looked up at call time), for the owners' calls."""
    return _siblings()[0](lambda method, path, query, body, **kw: get(path, profile, query), profile or "")


def pipeline(pipeline_id, profile=None):
    """The pipeline: name, spec, state, ..."""
    return _siblings()[1].get(via(profile), pipeline_id)


def events(pipeline_id, profile=None, max_events=250):
    """The pipeline's newest events (with details), newest first."""
    return _siblings()[2].events(via(profile), pipeline_id, max_events=max_events)


def iter_events(pipeline_id, profile=None, limit=None):
    """The pipeline's events, newest first, a page at a time as the caller goes."""
    yield from _siblings()[2].iter_events(via(profile), pipeline_id, limit=limit)


def host(profile=None):
    """The workspace URL."""
    return _rest(profile).host


def connection(name, profile=None):
    """The UC connection (its options never hold the password)."""
    return _siblings()[3].connection(via(profile), name)


def tables(catalog, schema, profile=None):
    """Every table in catalog.schema, all pages."""
    return list(_siblings()[3].tables(via(profile), catalog, schema))
