#!/usr/bin/env python3
"""bin/check_parts.py [--baseline] [--root DIR]: FlowThrough's parts (skills/lfc-flowthrough/parts.yaml) and the rule
that a module imports only its own part and the parts listed before it.

Every .py under skills/*/scripts is a module (its dotted name from the scripts folder). Each import, at any depth, is
an edge (lfc_packages.smoke.module_imports); a module in a part reaches every module through the library modules (in
no part) it imports. Reaching a later part, or compose from a part other than test, is a crossing. A crossing fails
unless parts-baseline.txt (beside parts.yaml) has its line, `<part> <module> -> <module>`; spec and hot may have none.
A baseline line that matches no crossing fails too, so the baseline only shrinks, and so does an entry of parts.yaml
that names no file.

  --baseline  print the baseline lines for the current crossings
  --root DIR  check another tree (bin/test_check_parts.py uses a fixture tree)

Exit 0 when clean, 1 with one line per problem. Stdlib only.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "skills/lfc-packages/scripts"))
from lfc_packages.repo import files  # noqa: E402  (a checkout's tracked files)
from lfc_packages.smoke import module_imports  # noqa: E402  (the one reader of a file's imports)
from lfc_packages.yamlish import parse_yaml  # noqa: E402

R = Path(__file__).resolve().parent.parent
PARTS = "skills/lfc-flowthrough/parts.yaml"
BASELINE = "skills/lfc-flowthrough/parts-baseline.txt"
STRICT = ("spec", "hot")   # parts no crossing is allowed for, baseline or not
COMPOSE, TEST = "compose", "test"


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


def part_map(spec: dict, mods: dict) -> tuple:
    """({path: part}, [problems: an entry that names no file]). A module entry covers its submodules."""
    of, problems = {}, []
    for part, entries in (spec.get("parts") or {}).items():
        for e in entries or []:
            hit = [p for m, p in mods.items() if m == e or m.startswith(e + ".")] if "/" not in e else \
                  [e] if e in mods.values() else []
            if not hit:
                problems.append(f"{PARTS}: {part}: {e} names no module or file")
            for p in hit:
                of[p] = part
    return of, problems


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


def crossings(order: list, of: dict, graph: dict, mods: dict) -> list:
    """[(part, from module, to module, path:line of the first import, via)]: each part module's crossings."""
    name = {p: m for m, p in mods.items()}
    rank = {part: i for i, part in enumerate(order)}
    out = []
    for src, part in sorted(of.items()):
        seen, todo = {src}, [(dst, line, []) for dst, line in graph.get(src, [])]
        while todo:
            dst, line, via = todo.pop(0)
            if dst in seen:
                continue
            seen.add(dst)
            to = of.get(dst)
            if to is None:   # a library: what it imports counts too
                todo += [(d, line, via + [name[dst]]) for d, _ in graph.get(dst, [])]
                continue
            bad = (to == COMPOSE and part not in (TEST, COMPOSE)) or \
                  (part != COMPOSE and to != COMPOSE and rank[to] > rank[part])
            if bad:
                out.append((part, name[src], name[dst], f"{src}:{line}", via))
    return out


def check(root: Path) -> tuple:
    """([problems], [baseline lines for the current crossings])."""
    spec = parse_yaml((root / PARTS).read_text())
    order = list((spec.get("parts") or {}).keys())
    mods = modules(root)
    of, problems = part_map(spec, mods)
    found = crossings(order, of, edges(root, mods), mods)
    lines = sorted({f"{part} {a} -> {b}" for part, a, b, _, _ in found})
    base_file = root / BASELINE
    base = {x.strip() for x in base_file.read_text().splitlines() if x.strip() and not x.startswith("#")} \
        if base_file.exists() else set()
    for part, a, b, at, via in found:
        key = f"{part} {a} -> {b}"
        if part in STRICT or key not in base:
            through = f" (through {' -> '.join(via)})" if via else ""
            problems.append(f"{at}: {part} module {a} imports {b}, a later part{through}")
    problems += [f"{BASELINE}: stale, no such crossing: {x}" for x in sorted(base - set(lines))]
    return problems, lines


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check FlowThrough's parts (parts.yaml): imports only from earlier parts.")
    ap.add_argument("--baseline", action="store_true", help="print the baseline lines for the current crossings")
    ap.add_argument("--root", type=Path, default=R, help="the repo to check (default: this checkout)")
    args = ap.parse_args(argv)
    problems, lines = check(args.root)
    if args.baseline:
        print("\n".join(lines))
        return 0
    for p in problems:
        print(p)
    print(f"parts: {len(lines)} crossings, {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
