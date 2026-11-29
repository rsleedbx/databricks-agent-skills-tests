"""check(root): every skill's package installs alone with pip, and each concern has one owner. From a checkout.

  declared   each sibling package it imports is in its pyproject's dependencies (or an extra's, for an optional part
             whose import is guarded), by the sibling's project name, bare:
             a URL there would pin one archive, and an install from another branch or tag would get that archive's
             siblings, or fail on two URLs for one name
  packaged   a package that a packaged skill imports has a pyproject of its own
  acyclic    no cycle between skills through those imports
  inside     no file read through __file__ and a parent folder (a wheel holds only the package: data goes in it);
             a sys.path insert to a sibling (the checkout fallback after an installed import) is allowed
  described  the pyproject's description is one sentence (docs/packages.md shows it)
  current    catalog.json and docs/packages.md are what the pyprojects and layers.yaml make (packages.py write)
  closed     an archive requirement ("<archive>#subdirectory=skills/<folder>") outside lfc_packages names a package
             that uses no sibling (or lfc-packages itself, to bootstrap): any other goes through install() or plan(),
             which give the whole closure from one archive (a sibling left out is looked up on PyPI by its bare name)
  owners     a concern in layers.yaml's owners: (an API path) appears only in its owners' files; owners-baseline.txt
             lists the copies not moved yet (a stale line fails, so it only shrinks). In a .py file, comments and
             docstrings don't count: a path named in prose isn't a call

Scripts beside the packages and tests are left out of declared/inside; the owners rule reads every tracked .py,
.yml and .json under skills/, bin/ and .claude/skills/ except tests.
"""
from __future__ import annotations

import ast
import re
from collections import defaultdict
from pathlib import Path

from . import repo

ESCAPE = re.compile(r"__file__.*[\"']\.\.[\"']")
OWNERS_BASELINE = "owners-baseline.txt"


def imports(root: Path, owner: dict) -> tuple:
    """({skill: {imported skill: first file}}, [(file, line) reading outside the package])."""
    need: dict = defaultdict(dict)
    escapes = []
    for pkg, skill in owner.items():
        for f in repo.files(root, f"skills/{skill}/scripts/{pkg}/*.py"):
            text = f.read_text()
            if text.startswith("# Databricks notebook source"):   # package-data run in a workspace, never imported
                continue
            rel = f.relative_to(root).as_posix()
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


def owners_map(root: Path) -> dict:
    """{concern: {"match": regex, "owners": [module], "why": text}} from layers.yaml's owners:."""
    out = {}
    for name, spec in (repo.layers_doc(root).get("owners") or {}).items():
        own = spec.get("owners") or []
        out[name] = {"match": spec.get("match", ""), "owners": own if isinstance(own, list) else [own],
                     "why": spec.get("why", "")}
    return out


def module_files(root: Path, module: str, owner: dict) -> list:
    """The files of a dotted module (a package's every file, or one module's .py), from the import package's skill; or
    a repo path (a script of the owner's skill outside its package, run by path), as is when it exists."""
    if "/" in module:
        return [module] if (root / module).is_file() else []
    top, *rest = module.split(".")
    skill = owner.get(top)
    if skill is None:
        return []
    base = root / "skills" / skill / "scripts" / top
    if not rest:
        return [p.relative_to(root).as_posix() for p in repo.files(root, f"skills/{skill}/scripts/{top}/*")]
    p = base.joinpath(*rest)
    hits = [p.with_suffix(".py")] if p.with_suffix(".py").is_file() else list(p.rglob("*.py")) if p.is_dir() else []
    return [h.relative_to(root).as_posix() for h in hits]


def code_text(text: str) -> str:
    """A .py file's text without its comments and docstrings (the text as it is when it doesn't parse)."""
    import io
    import tokenize
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return text
    lines = text.splitlines(keepends=True)
    drop = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and body \
                and isinstance(body[0], ast.Expr) and isinstance(getattr(body[0], "value", None), ast.Constant) \
                and isinstance(body[0].value.value, str):
            drop.update(range(body[0].lineno - 1, body[0].end_lineno))
    out = ["\n" if i in drop else ln for i, ln in enumerate(lines)]
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type == tokenize.COMMENT:
                r, c = tok.start[0] - 1, tok.start[1]
                if r not in drop:
                    out[r] = out[r][:c] + "\n"
    except (tokenize.TokenError, IndentationError):
        pass
    return "".join(out)


def owner_copies(root: Path, owners: dict, owner: dict) -> list:
    """[(concern, file)] for every file outside a concern's owners that matches it."""
    own_files = {c: {f for m in spec["owners"] for f in module_files(root, m, owner)} for c, spec in owners.items()}
    pats = {c: re.compile(spec["match"]) for c, spec in owners.items() if spec["match"]}
    out = []
    for f in repo.files(root, "skills/*.py", "skills/*.yml", "skills/*.json", "bin/*.py", ".claude/skills/*.py"):
        rel = f.relative_to(root).as_posix()
        if "/tests/" in rel or f.name.startswith("test_"):
            continue
        try:
            text = f.read_text()
        except UnicodeDecodeError:
            continue
        if f.suffix == ".py":
            text = code_text(text)
        for c, pat in pats.items():
            if rel not in own_files[c] and pat.search(text):
                out.append((c, rel))
    return sorted(out)


def check(root: Path) -> tuple:
    """(the imports between skills, [problem lines])."""
    owner = repo.packages(root)
    need, escapes = imports(root, owner)
    problems = []
    for skill in sorted(set(owner.values())):
        proj = repo.project(root, skill)
        if proj is None:
            continue
        for dst, where in sorted(need.get(skill, {}).items()):
            dep = repo.project(root, dst)
            if dep is None:
                problems.append(f"packaged {skill} imports {dst} ({where}), which has no scripts/pyproject.toml: add one")
            elif (ref := proj["requires"].get(dep["name"].lower(), proj["optional"].get(dep["name"].lower()))) is None:
                problems.append(f"declared: {skill} imports {dst} ({where}): add \"{dep['name']}\" to its pyproject's "
                                "dependencies")
            elif "@" in ref:
                problems.append(f"declared: {skill}'s dependency \"{ref}\": the bare name \"{dep['name']}\" (the "
                                "installer gives every sibling from one archive)")
        d = proj["description"]
        if not d or ". " in d or len(d) > 200:
            problems.append(f"described: {proj['folder']}/pyproject.toml: the description in one sentence of at "
                            f"most 200 characters (docs/packages.md shows it): {d!r}")
    for c in cycles({s: set(d) for s, d in need.items()}):
        problems.append(f"acyclic: {' -> '.join(c + c[:1])}: move the shared code down to one skill the others import")
    for rel, n in escapes:
        problems.append(f"inside: {rel}:{n} reads outside its package through __file__ and a parent folder: move "
                        "the file into the package (package-data)")
    cat = repo.build_catalog(root)
    for rel, text in ((repo.CATALOG, repo.catalog_text(cat)), (repo.DOCS, repo.docs_text(cat, owner, root))):
        p = root / rel
        if (root / "skills/lfc-packages").is_dir() and (not p.is_file() or p.read_text() != text):
            problems.append(f"current: {rel} is stale: python3 skills/lfc-packages/scripts/packages.py write")
    problems += check_closed(root, cat)
    problems += check_owners(root, owner)
    return need, problems


SUBDIR = re.compile(r"[#]subdirectory=(skills/[\w.-]+(?:/scripts)?)")


def check_closed(root: Path, cat: dict) -> list:
    by_folder = {p["folder"]: pip for pip, p in cat.items()}
    problems = []
    for f in repo.files(root, "skills/*", "bin/*", ".claude/skills/*", "docs/*", "*.md"):
        rel = f.relative_to(root).as_posix()
        if rel.startswith("skills/lfc-packages/") or "/tests/" in rel or f.name.startswith("test_"):
            continue
        try:
            text = f.read_text()
        except (UnicodeDecodeError, OSError):
            continue
        for n, line in enumerate(text.splitlines(), 1):
            for m in SUBDIR.finditer(line):
                pip = by_folder.get(m.group(1))
                if pip and pip != "lfc-packages" and cat[pip]["uses"]:
                    problems.append(f"closed: {rel}:{n} installs {pip} by its archive URL, without "
                                    f"{', '.join(cat[pip]['uses'])}: lfc_packages.install([\"{pip}\"], ref=...) "
                                    "(or plan() for a job's environment)")
    return problems


def check_owners(root: Path, owner: dict) -> list:
    owners = owners_map(root)
    problems = []
    for c, spec in owners.items():
        for m in spec["owners"]:
            if not module_files(root, m, owner):
                problems.append(f"owners: {c}'s owner {m} is no module in this repo")
    found = set(owner_copies(root, owners, owner))
    base_path = root / OWNERS_BASELINE
    base = set()
    for line in (base_path.read_text().splitlines() if base_path.is_file() else []):
        line = line.split("#", 1)[0].strip()
        if line:
            c, _, f = line.partition(": ")
            base.add((c.strip(), f.strip()))
    for c, f in sorted(found - base):
        problems.append(f"owners: {f} does {c} itself: call {' or '.join(owners[c]['owners'])} "
                        f"({owners[c]['why'] or 'its owner'})")
    for c, f in sorted(base - found):
        problems.append(f"owners: {OWNERS_BASELINE} lists {c}: {f}, which no longer does it: remove the line")
    return problems


def baseline(root: Path) -> str:
    """owners-baseline.txt's lines for today's copies."""
    owner = repo.packages(root)
    return "".join(f"{c}: {f}\n" for c, f in owner_copies(root, owners_map(root), owner))
