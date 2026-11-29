"""Which packages to install together, from which archive: the catalog shipped in this package, plan() and install().

Every sibling dependency in this repo's pyprojects is a bare name, so pip would look for it on PyPI; plan() gives
each package of the closure as "<name> @ <archive>#subdirectory=<folder>", all from one archive, in one pip command.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

REPO = "https://github.com/rsleedbx/databricks-agent-skills-tests"
CATALOG = Path(__file__).resolve().parent / "catalog.json"


def archive(ref: str = "main") -> str:
    """The repo's zip at a branch, tag or commit; an archive URL (a widget's old value) is returned as it is."""
    return ref if "://" in ref else f"{REPO}/archive/{ref}.zip"


def catalog() -> dict:
    """{pip name: {skill, layer, folder, imports, uses, requires, description, package_data}} as of this install."""
    return json.loads(CATALOG.read_text())["packages"]


def owners() -> dict:
    """{concern: {"match": regex, "owners": [module or repo path], "why"}}: layers.yaml's owners: as of this install,
    so a repo that installs the packages can check its own copies against them."""
    return json.loads(CATALOG.read_text()).get("owners") or {}


def resolve(name: str, cat: dict | None = None) -> str:
    """A pip name from a pip name, a skill folder name or an import name (an extra, [name], dropped)."""
    cat = catalog() if cat is None else cat
    name = name.split("[")[0]
    key = name.strip().lower().replace("_", "-")
    for pip, p in cat.items():
        if key in (pip, p["skill"]) or name in p["imports"]:
            return pip
    raise KeyError(f"no package {name!r} in this repo: one of {', '.join(sorted(cat))}")


def _extras(n: str) -> list:
    return [e.strip() for e in n.split("[", 1)[1].rstrip("]").split(",")] if "[" in n else []


def extra_requires(names, cat: dict | None = None) -> list:
    """The third-party requirements of the extras asked for (lfc-source-contract[mysql]: pymysql), in order."""
    cat = catalog() if cat is None else cat
    out: list = []
    for n in [names] if isinstance(names, str) else names:
        pip = resolve(n, cat)
        for e in _extras(n):
            out += [x for x in (cat[pip].get("extra_requires") or {}).get(e, []) if x not in out]
    return out


def closure(names, cat: dict | None = None) -> list:
    """The named packages and every sibling they use, each after the ones it uses."""
    cat = catalog() if cat is None else cat
    out: list = []

    def visit(pip, path):
        if pip in out:
            return
        if pip in path:
            raise ValueError(f"cycle: {' -> '.join(path + [pip])}")
        for dep in cat[pip]["uses"]:
            visit(dep, path + [pip])
        out.append(pip)
    for n in [names] if isinstance(names, str) else names:
        pip = resolve(n, cat)
        for e in _extras(n):   # name[extra]: the extra's siblings too (lfc-lakehouse-builder[source])
            if e not in (cat[pip].get("extras") or {}):
                raise KeyError(f"{pip} has no extra {e!r}: {', '.join(cat[pip].get('extras') or {}) or 'none'}")
            for dep in cat[pip]["extras"][e]:
                visit(dep, [pip])
        visit(pip, [])
    return out


def plan(names, ref: str = "main", local: str | Path | None = None, cat: dict | None = None,
         urls: bool = False) -> list:
    """pip requirements for the closure: from the archive at ref, or from a checkout at local (file:// URLs).

    "<name> @ <url>" by default (uv needs the name: two URLs into one archive, by subdirectory alone, confuse it);
    urls=True gives the URLs alone, for a job's or pipeline's environment dependencies, which pass each line to pip
    unquoted, so the spaces around @ would split it (pip names a URL requirement from its metadata)."""
    cat = catalog() if cat is None else cat
    if local is not None:
        root = Path(local).resolve()
        where = {p: (root / cat[p]["folder"]).as_uri() for p in closure(names, cat)}
    else:
        a = archive(ref)
        where = {p: f"{a}#subdirectory={cat[p]['folder']}" for p in closure(names, cat)}
    extra = extra_requires(names, cat)   # a URL requirement can't carry an extra: its drivers are named here
    return (list(where.values()) if urls else [f"{p} @ {u}" for p, u in where.items()]) + extra


def install(names, ref: str = "main", local: str | Path | None = None, quiet: bool = True, pip_args=()) -> list:
    """pip install the closure into this Python (a laptop venv, a notebook or a job; a notebook then restarts Python
    with dbutils.library.restartPython()). Returns the requirements it installed."""
    reqs = plan(names, ref, local)
    cmd = [sys.executable, "-m", "pip", "install", "--disable-pip-version-check", *(["-q"] if quiet else []),
           *pip_args, *reqs]
    subprocess.check_call(cmd)
    return reqs
