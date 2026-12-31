#!/usr/bin/env python3
"""bin/check_parts.py [--baseline] [--root DIR] [--changed BASE]: FlowThrough's parts and routes (skills/lfc-flowthrough/
parts.yaml) and the rules that keep one applier under every route.

Every .py under skills/*/scripts is a module (its dotted name from the scripts folder). Each import, at any depth, is an
edge (lfc_packages.smoke.module_imports). Four rules; each finding is a baseline line (parts-baseline.txt):

  parts    a part's module reaches a later part, or compose from a part other than test: `<part> <module> -> <module>`.
           spec and hot have no baseline lines.
  applier  a module of the applier (parts.yaml applier:) reaches a route's module: `applier <module> -> <module>`.
  routes   a route's module reaches a module of a route it isn't in: `route <route> <module> -> <module>`. A module in
           several routes (lfc_gateway_control serves gateway and integrated_cdc) may reach only modules of all of them.
  calls    a call of an applier entry (parts.yaml applier_entries:, the engine: applier modules only; routes call the
           route_entries: function of an applier module instead, which parts.yaml names and this check validates)
           outside the applier modules: `call <module>:<function> -> <entry>`.

Reaches go through library modules (in no part or route), as a crossing does. A finding fails unless the baseline has
its line; a baseline line matching no finding fails too, so the baseline only shrinks. An entry naming no file fails.

  --baseline       print the baseline lines for the current findings
  --root DIR       check another tree (bin/test_check_parts.py uses a fixture tree)
  --changed BASE   also fail a diff (BASE...HEAD, committed changes) that changes a route's module and an applier module, unless a commit in
                   BASE..HEAD has the trailer `Applier-change: <why it applies to every route>`. Skipped (a note, no
                   failure) when there is no git or no such base.

Exit 0 when clean, 1 with one line per problem. Stdlib only.
"""
from __future__ import annotations

import argparse
import ast
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "skills/lfc-packages/scripts"))
from lfc_packages.repo import files  # noqa: E402  (a checkout's tracked files)
from lfc_packages.smoke import module_aliases, module_imports  # noqa: E402  (the one reader of a file's imports)
from lfc_packages.yamlish import parse_yaml  # noqa: E402

R = Path(__file__).resolve().parent.parent
PARTS = "skills/lfc-flowthrough/parts.yaml"
BASELINE = "skills/lfc-flowthrough/parts-baseline.txt"
STRICT = ("spec", "hot")   # parts no crossing is allowed for, baseline or not
COMPOSE, TEST = "compose", "test"
TRAILER = "Applier-change"


def modules(root: Path) -> dict:
    """{dotted module name: repo-relative path} for every tracked .py under skills/*/scripts (tests left out; the first
    of two files with one name wins)."""
    out = {}
    for f in sorted(files(root, "skills/*/scripts/*.py")):
        rel = f.relative_to(root)
        scripts = Path(*rel.parts[:3])
        parts = list(f.relative_to(root / scripts).with_suffix("").parts)
        if "tests" in parts:
            continue
        if parts[-1] == "__init__":
            parts = parts[:-1]
        if parts:
            out.setdefault(".".join(parts), rel.as_posix())
    return out


def hits(entry: str, mods: dict) -> list:
    """The repo paths an entry names: a file (it has a /), or a module and its submodules."""
    if "/" in entry:
        return [entry] if entry in mods.values() else []
    return [p for m, p in mods.items() if m == entry or m.startswith(entry + ".")]


def owners(spec: dict, mods: dict) -> tuple:
    """({path: part}, {path: frozenset of route names}, set of applier paths, [problems]) from parts.yaml. A module is in
    one part or in some routes, never both; the applier's modules are any of these."""
    of, route_of, applier, problems = {}, {}, set(), []
    for part, entries in (spec.get("parts") or {}).items():
        for e in entries or []:
            hit = hits(e, mods)
            if not hit:
                problems.append(f"{PARTS}: {part}: {e} names no module or file")
            for p in hit:
                of[p] = part
    for route, entries in (spec.get("routes") or {}).items():
        for e in entries or []:
            hit = hits(e, mods)
            if not hit:
                problems.append(f"{PARTS}: routes {route}: {e} names no module or file")
            for p in hit:
                route_of[p] = route_of.get(p, frozenset()) | {route}
    for e in spec.get("applier") or []:
        hit = hits(e, mods)
        if not hit:
            problems.append(f"{PARTS}: applier: {e} names no module or file")
        applier |= set(hit)
    for p in sorted(set(of) & set(route_of)):
        problems.append(f"{PARTS}: {p} is in part {of[p]} and in route {', '.join(sorted(route_of[p]))}: one or the other")
    for p in sorted(applier & set(route_of)):
        problems.append(f"{PARTS}: {p} is in the applier and in a route: the applier reaches no route")
    return of, route_of, applier, problems


def _top_level(path: Path) -> set:
    """The names a module binds at its top level: functions, classes, assignments."""
    try:
        tree = ast.parse(path.read_text())
    except (OSError, SyntaxError, UnicodeDecodeError):
        return set()
    out = set()
    for s in tree.body:
        if isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            out.add(s.name)
        elif isinstance(s, ast.Assign):
            out |= {t.id for t in s.targets if isinstance(t, ast.Name)}
    return out


def entries_of(spec: dict, mods: dict, root: Path) -> tuple:
    """({dotted entry: (module, function)}, [problems]): parts.yaml's applier_entries:, each a top-level function of its
    module."""
    out, problems = {}, []
    for e in spec.get("applier_entries") or []:
        mod, _, fn = e.rpartition(".")
        if mod not in mods:
            problems.append(f"{PARTS}: applier_entries: {e} names no module")
        elif fn not in _top_level(root / mods[mod]):
            problems.append(f"{PARTS}: applier_entries: {e}: {mod} has no top-level {fn}")
        else:
            out[e] = (mod, fn)
    return out, problems


def edges(root: Path, mods: dict) -> dict:
    """{path: [(imported path, line)]}: each module's imports of modules in this tree."""
    by_path = {p: m for m, p in mods.items()}
    known = set(mods)
    out = {}
    for p, m in by_path.items():
        got = []
        for name, line in module_imports(str(root / p), m, known):
            while name and name not in mods:
                name = name.rpartition(".")[0]
            if name and mods[name] != p:
                got.append((mods[name], line))
        out[p] = got
    return out


def first_hits(src: str, graph: dict, end, name: dict) -> list:
    """[(end path, path:line of the first import from src, the library modules crossed)]: the first module that `end`
    holds on each path from src. Modules that aren't ends are passed through (a library counts; so does a part)."""
    seen, todo, out = {src}, [(dst, line, []) for dst, line in graph.get(src, [])], []
    while todo:
        dst, line, via = todo.pop(0)
        if dst in seen:
            continue
        seen.add(dst)
        if end(dst):
            out.append((dst, line, via))
            continue
        todo += [(d, line, via + [name[dst]]) for d, _ in graph.get(dst, [])]
    return out


def crossings(order: list, of: dict, graph: dict, name: dict) -> list:
    """[(part, from module, to module, path:line of the first import, via)]: each part module's crossings."""
    rank = {part: i for i, part in enumerate(order)}
    out = []
    for src, part in sorted(of.items()):
        for dst, line, via in first_hits(src, graph, lambda d: d in of, name):
            to = of[dst]
            bad = (to == COMPOSE and part not in (TEST, COMPOSE)) or \
                  (part != COMPOSE and to != COMPOSE and rank[to] > rank[part])
            if bad:
                out.append((part, name[src], name[dst], f"{src}:{line}", via))
    return out


class _Calls(ast.NodeVisitor):
    """The calls of applier entries in one module, each with the function it is in ('<module>' at the top)."""

    def __init__(self, aliases: dict, entries: set):
        self.aliases, self.entries, self.scope, self.found = aliases, entries, ["<module>"], []

    def _scoped(self, node):
        self.scope.append(node.name)
        self.generic_visit(node)
        self.scope.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scoped

    def visit_Call(self, node):
        dotted = _dotted(node.func, self.aliases)
        if dotted in self.entries:
            self.found.append((self.scope[-1], dotted, node.lineno))
        self.generic_visit(node)


def _dotted(node, aliases: dict):
    """The dotted name a call's function stands for through the file's import aliases (None for a local name)."""
    attrs = []
    while isinstance(node, ast.Attribute):
        attrs.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name) or node.id not in aliases:
        return None
    return ".".join([aliases[node.id], *reversed(attrs)])


def lane_findings(route_of: dict, applier: set, graph: dict, name: dict) -> list:
    """[(baseline line, problem)] for the applier and routes rules."""
    out = []
    ends = lambda d: d in route_of   # noqa: E731
    for src in sorted(applier):
        for dst, line, via in first_hits(src, graph, ends, name):
            through = f" (through {' -> '.join(via)})" if via else ""
            out.append((f"applier {name[src]} -> {name[dst]}",
                        f"{src}:{line}: applier module {name[src]} imports {name[dst]}, a route's module{through}"))
    for src, routes in sorted(route_of.items()):
        for dst, line, via in first_hits(src, graph, ends, name):
            if routes <= route_of[dst]:
                continue
            label, through = "+".join(sorted(routes)), f" (through {' -> '.join(via)})" if via else ""
            out.append((f"route {label} {name[src]} -> {name[dst]}",
                        f"{src}:{line}: route {label} module {name[src]} imports {name[dst]}, another route's module{through}"))
    return out


def route_entries_problems(spec: dict, mods: dict, root: Path, applier: set) -> list:
    """Problems with parts.yaml's route_entries: the entries a route may call (the one sanctioned route entry, a
    function of an applier module; the engine behind it, applier_entries, stays the applier's own)."""
    out = []
    for e in spec.get("route_entries") or []:
        mod, _, fn = e.rpartition(".")
        if mod not in mods:
            out.append(f"{PARTS}: route_entries: {e} names no module")
        elif mods[mod] not in applier:
            out.append(f"{PARTS}: route_entries: {e}: {mod} is not an applier module (parts.yaml applier:)")
        elif fn not in _top_level(root / mods[mod]):
            out.append(f"{PARTS}: route_entries: {e}: {mod} has no top-level {fn}")
    return out


def call_findings(root: Path, name: dict, entries: dict, applier: set) -> list:
    """[(baseline line, problem)] for the applier entries called outside the applier modules."""
    out, names = [], set(entries)
    for p, m in sorted(name.items()):
        if p in applier:
            continue
        try:
            tree = ast.parse((root / p).read_text())
        except (OSError, SyntaxError, UnicodeDecodeError):
            continue
        aliases = module_aliases(str(root / p), m)
        if not aliases:
            continue
        finder = _Calls(aliases, names)
        finder.visit(tree)
        for func, entry, line in finder.found:
            out.append((f"call {m}:{func} -> {entry}",
                        f"{p}:{line}: {m}:{func} calls {entry}, an applier entry, outside the applier modules"))
    return out


def analyse(root: Path) -> tuple:
    """([problems], [baseline lines for the current findings], {path: routes}, applier paths)."""
    spec = parse_yaml((root / PARTS).read_text())
    order = list((spec.get("parts") or {}).keys())
    mods = modules(root)
    name = {p: m for m, p in mods.items()}
    of, route_of, applier, problems = owners(spec, mods)
    entries, more = entries_of(spec, mods, root)
    problems += more
    problems += route_entries_problems(spec, mods, root, applier)
    graph = edges(root, mods)
    found = []   # (baseline line, problem, strict)
    for part, a, b, at, via in crossings(order, of, graph, name):
        through = f" (through {' -> '.join(via)})" if via else ""
        found.append((f"{part} {a} -> {b}", f"{at}: {part} module {a} imports {b}, a later part{through}",
                      part in STRICT))
    found += [(k, t, False) for k, t in lane_findings(route_of, applier, graph, name)]
    found += [(k, t, False) for k, t in call_findings(root, name, entries, applier)]
    lines = sorted({key for key, _, _ in found})
    base_file = root / BASELINE
    base = {x.strip() for x in base_file.read_text().splitlines() if x.strip() and not x.startswith("#")} \
        if base_file.exists() else set()
    shown = set()
    for key, text, strict in found:
        if (strict or key not in base) and text not in shown:
            shown.add(text)
            problems.append(text)
    problems += [f"{BASELINE}: stale, no such crossing: {x}" for x in sorted(base - set(lines))]
    return problems, lines, route_of, applier


def check(root: Path) -> tuple:
    """([problems], [baseline lines for the current findings])."""
    problems, lines, _, _ = analyse(root)
    return problems, lines


def git(root: Path, *args: str):
    """The stdout of a git command in root, or None (no git, or the command fails)."""
    try:
        return subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return None


def change_check(root: Path, base: str, route_of: dict, applier: set) -> tuple:
    """([problems], note): a diff base...HEAD that changes a route's module and an applier module needs a commit trailer
    in base..HEAD. note says why it was skipped (no git, or no such base), else ''."""
    if git(root, "rev-parse", "--verify", "-q", f"{base}^{{commit}}") is None:
        return [], f"parts --changed: skipped, no git or no base {base}"
    changed = sorted(set((git(root, "diff", "--name-only", f"{base}...HEAD") or "").splitlines()))
    routes = {}
    for p in changed:
        if p in route_of:
            routes.setdefault("+".join(sorted(route_of[p])), []).append(p)
    touched = [p for p in changed if p in applier]
    if not routes or not touched:
        return [], ""
    log = git(root, "log", "--format=%B", f"{base}..HEAD") or ""
    if re.search(rf"^{TRAILER}:\s*\S", log, re.M):
        return [], ""
    return [f"{base}...HEAD: route {r} changed ({', '.join(fs)}) with the applier ({', '.join(touched)}): one applier "
            f"serves every route, so a change to both needs a commit trailer `{TRAILER}: <why it applies to every "
            f"route>` in {base}..HEAD" for r, fs in sorted(routes.items())], ""


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check FlowThrough's parts and routes (parts.yaml): imports only from "
                                             "earlier parts, one applier under every route.")
    ap.add_argument("--baseline", action="store_true", help="print the baseline lines for the current findings")
    ap.add_argument("--root", type=Path, default=R, help="the repo to check (default: this checkout)")
    ap.add_argument("--changed", metavar="BASE", help="also check the diff BASE...HEAD for a route and the applier changed "
                                                      "together without an Applier-change trailer")
    args = ap.parse_args(argv)
    problems, lines, route_of, applier = analyse(args.root)
    if args.baseline:
        print("\n".join(lines))
        return 0
    note = ""
    if args.changed:
        extra, note = change_check(args.root, args.changed, route_of, applier)
        problems += extra
    for p in problems:
        print(p)
    if note:
        print(note)
    print(f"parts: {len(lines)} findings (crossings, applier and route reaches, applier calls), {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
