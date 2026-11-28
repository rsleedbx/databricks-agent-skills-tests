#!/usr/bin/env python3
"""bin/check_packages.py [--report] [--root DIR]: every skill's Python package installs alone with pip.

A skill's package is a folder with __init__.py in skills/<skill>/scripts/; one pyproject.toml (in scripts/, else in the
skill's folder) makes it a pip package. Other repos, workspace notebooks and Genie Code install it with the siblings it
needs in one pip command, each from the same archive (any branch or tag): "<name> @ <archive>#subdirectory=<folder>".
Checked, from the packages' own code (scripts beside them and tests are left out):

  declared   each sibling package it imports is in its pyproject's dependencies by that sibling's project name, bare:
             a URL there would pin one archive (main), and an install from another branch or tag would get main's
             siblings, or fail on two URLs for one name
  packaged   a package that a packaged skill imports has a pyproject of its own
  acyclic    no cycle between skills through those imports
  inside     no file read through __file__ and '..' (a wheel holds only the package: data goes in it, package-data);
             a sys.path insert to a sibling (the checkout fallback after an installed import) is allowed

Exit 0 when clean, 1 with one line per problem. Stdlib only, any Python 3 (pyproject read for its name and
dependencies only, the form this repo writes them in).
"""
from __future__ import annotations

import argparse
import ast
import re
import sys
from collections import defaultdict
from pathlib import Path

R = Path(__file__).resolve().parent.parent
NAME = re.compile(r"^\s*([A-Za-z0-9._-]+)")
ESCAPE = re.compile(r"__file__.*[\"']\.\.[\"']")


def packages(root: Path) -> dict:
    """{package: skill} for every skills/<skill>/scripts/<package>/__init__.py."""
    out = {}
    for init in sorted((root / "skills").glob("*/scripts/*/__init__.py")):
        out[init.parent.name] = init.parts[-4]
    return out


def project(root: Path, skill: str) -> tuple | None:
    """(project name, {dependency name: its requirement text}, the pyproject's folder) from the skill's pyproject, or
    None when it has none."""
    for folder in (f"skills/{skill}/scripts", f"skills/{skill}"):
        p = root / folder / "pyproject.toml"
        if p.is_file():
            name, reqs = read_project(p.read_text())
            return name, {m.group(1).lower(): x for x in reqs for m in [NAME.match(x)] if m}, folder
    return None


def read_project(text: str) -> tuple:
    """(name, [dependency strings]) of the [project] table: its name = "..." and dependencies = [...] (one string an
    entry, on one line or many)."""
    m = re.search(r"^\[project\]\s*$(.*?)(?=^\[|\Z)", text, re.M | re.S)
    body = m.group(1) if m else ""
    name = re.search(r'^name\s*=\s*"([^"]*)"', body, re.M)
    start = re.search(r"^dependencies\s*=\s*\[", body, re.M)
    deps, quote, i = [], None, start.end() if start else len(body)
    while i < len(body):   # up to the ] outside a string: psycopg[binary] holds brackets
        c = body[i]
        if quote is not None:
            if c == '"':
                deps.append(quote)
                quote = None
            else:
                quote += c
        elif c == '"':
            quote = ""
        elif c == "]":
            break
        i += 1
    return (name.group(1) if name else ""), deps


def imports(root: Path, owner: dict) -> tuple:
    """({skill: {imported skill: first file}}, [(file, line) reading outside the package])."""
    need: dict = defaultdict(dict)
    escapes = []
    for pkg, skill in owner.items():
        for f in sorted((root / "skills" / skill / "scripts" / pkg).rglob("*.py")):
            if "__pycache__" in f.parts:
                continue
            text = f.read_text()
            rel = f.relative_to(root).as_posix()
            # a sys.path line is the checkout fallback for a sibling package (installed first, else beside it), not a read
            escapes += [(rel, n) for n, line in enumerate(text.splitlines(), 1)
                        if ESCAPE.search(line) and "sys.path" not in line]
            for node in ast.walk(ast.parse(text)):
                if isinstance(node, ast.Import):
                    mods = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    mods = [node.module]
                else:
                    continue
                for m in mods:
                    dst = owner.get(m.split(".")[0])
                    if dst and dst != skill:
                        need[skill].setdefault(dst, rel)
    return need, escapes


def cycles(edges: dict) -> list:
    """Each cycle once, as a list of skills starting at its smallest name."""
    found, seen = set(), set()

    def walk(n, path):
        for m in sorted(edges.get(n, ())):
            if m in path:
                c = path[path.index(m):]
                k = c.index(min(c))
                found.add(tuple(c[k:] + c[:k]))
            elif (n, m) not in seen:
                seen.add((n, m))
                walk(m, path + [m])
    for n in sorted(edges):
        walk(n, [n])
    return [list(c) for c in sorted(found)]


def check(root: Path) -> tuple:
    owner = packages(root)
    need, escapes = imports(root, owner)
    problems = []
    for skill in sorted(set(owner.values())):
        proj = project(root, skill)
        if proj is None:
            continue
        for dst, where in sorted(need.get(skill, {}).items()):
            dep = project(root, dst)
            if dep is None:
                problems.append(f"packaged {skill} imports {dst} ({where}), which has no scripts/pyproject.toml: add one")
            elif (ref := proj[1].get(dep[0].lower())) is None:
                problems.append(f"declared: {skill} imports {dst} ({where}): add \"{dep[0]}\" to its pyproject's "
                                "dependencies")
            elif "@" in ref:
                problems.append(f"declared: {skill}'s dependency \"{ref}\": the bare name \"{dep[0]}\" (the installer "
                                "gives every sibling from one archive)")
    for c in cycles({s: set(d) for s, d in need.items()}):
        problems.append(f"acyclic: {' -> '.join(c + c[:1])}: move the shared code down to one skill the others import")
    for rel, n in escapes:
        problems.append(f"inside: {rel}:{n} reads outside its package through __file__ and '..': move the file into "
                        "the package (package-data)")
    return need, problems


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check that each skill's package installs alone with pip.")
    ap.add_argument("--report", action="store_true", help="print each skill's imports of other skills")
    ap.add_argument("--root", type=Path, default=R, help="the repo to check (default: this checkout)")
    a = ap.parse_args(argv)
    need, problems = check(a.root)
    if a.report:
        for s in sorted(need):
            print(f"{s} -> {', '.join(sorted(need[s]))}")
    for p in problems:
        print(p)
    print(f"packages: {sum(len(d) for d in need.values())} imports between skills, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
