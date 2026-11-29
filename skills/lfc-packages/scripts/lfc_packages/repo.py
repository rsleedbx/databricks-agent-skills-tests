"""From a checkout of the repo: its packages (catalog.json, shipped in lfc_packages) and docs/packages.md, both
generated from the pyprojects and layers.yaml, so check() can say when either is stale."""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

from .yamlish import parse_yaml

NAME = re.compile(r"^\s*([A-Za-z0-9._-]+)")
DOCS = "docs/packages.md"
CATALOG = "skills/lfc-packages/scripts/lfc_packages/catalog.json"


def files(root: Path, *patterns: str) -> list:
    """Tracked files and new ones not ignored (a build/ or egg-info copy is neither), or every file when root isn't
    a git checkout."""
    try:
        out = subprocess.run(["git", "-C", str(root), "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--",
                              *patterns], capture_output=True,
                             text=True, check=True).stdout
        found = [root / p for p in out.split("\0") if p]
        if found or (root / ".git").exists():
            return [p for p in found if p.is_file()]
    except (OSError, subprocess.CalledProcessError):
        pass
    import fnmatch
    return sorted(p for p in root.rglob("*") if p.is_file() and "__pycache__" not in p.parts
                  and any(fnmatch.fnmatch(p.relative_to(root).as_posix(), x) for x in patterns))


def read_project(text: str) -> dict:
    """The [project] table's name, description and dependencies, and [tool.setuptools.package-data], from a
    pyproject in the form this repo writes them (one string an entry, dependencies on one line or many)."""
    m = re.search(r"^\[project\]\s*$(.*?)(?=^\[|\Z)", text, re.M | re.S)
    body = m.group(1) if m else ""
    name = re.search(r'^name\s*=\s*"([^"]*)"', body, re.M)
    desc = re.search(r'^description\s*=\s*"([^"]*)"', body, re.M)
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
    data = {}
    m = re.search(r"^\[tool\.setuptools\.package-data\]\s*$(.*?)(?=^\[|\Z)", text, re.M | re.S)
    for line in (m.group(1) if m else "").splitlines():
        k = re.match(r'^\s*"?([\w.]+)"?\s*=\s*\[(.*)\]', line)
        if k:
            data[k.group(1)] = re.findall(r'"([^"]*)"', k.group(2))
    extras = {}
    m = re.search(r"^\[project\.optional-dependencies\]\s*$(.*?)(?=^\[|\Z)", text, re.M | re.S)
    for line in (m.group(1) if m else "").splitlines():
        k = re.match(r'^\s*([\w-]+)\s*=\s*\[(.*)\]', line)
        if k:
            extras[k.group(1)] = re.findall(r'"([^"]*)"', k.group(2))
    return {"name": name.group(1) if name else "", "description": desc.group(1) if desc else "",
            "dependencies": deps, "package_data": data, "extras": extras}


def packages(root: Path) -> dict:
    """{import package: skill} for every skills/<skill>/scripts/<package>/__init__.py."""
    out = {}
    for init in sorted(files(root, "skills/*/scripts/*/__init__.py")):
        rel = init.relative_to(root).parts
        if len(rel) == 5:
            out[rel[3]] = rel[1]
    return out


def project(root: Path, skill: str) -> dict | None:
    """The skill's pyproject (in scripts/, else in the skill's folder) and that folder, or None when it has none."""
    for folder in (f"skills/{skill}/scripts", f"skills/{skill}"):
        p = root / folder / "pyproject.toml"
        if p.is_file():
            proj = read_project(p.read_text())
            proj["folder"] = folder
            proj["requires"] = {m.group(1).lower(): x for x in proj["dependencies"] for m in [NAME.match(x)] if m}
            proj["optional"] = {m.group(1).lower(): x for xs in proj["extras"].values() for x in xs
                                for m in [NAME.match(x)] if m}
            return proj
    return None


def layers_doc(root: Path) -> dict:
    """layers.yaml, read (empty when there is none)."""
    return parse_yaml((root / "layers.yaml").read_text()) if (root / "layers.yaml").is_file() else {}


def layers(root: Path) -> dict:
    """{skill: layer} from layers.yaml."""
    doc = layers_doc(root)
    return {s: name for name, spec in (doc.get("layers") or {}).items() if isinstance(spec, dict)
            for s in (spec.get("skills") or [])}


def build_catalog(root: Path) -> dict:
    """{pip name: entry} for every skill with a pyproject: what plan() and docs/packages.md are made from."""
    owner = packages(root)
    layer = layers(root)
    by_skill: dict = {}
    for pkg, skill in owner.items():
        by_skill.setdefault(skill, []).append(pkg)
    projects = {s: project(root, s) for s in sorted(by_skill)}
    pip_of = {p["name"].lower(): s for s, p in projects.items() if p}
    out = {}
    for skill, proj in projects.items():
        if not proj:
            continue
        uses = sorted(n for n in proj["requires"] if n in pip_of)
        out[proj["name"]] = {
            "skill": skill, "layer": layer.get(skill, ""), "folder": proj["folder"], "imports": sorted(by_skill[skill]),
            "uses": uses, "requires": sorted(x for n, x in proj["requires"].items() if n not in pip_of),
            "description": proj["description"], "package_data": proj["package_data"],
            "extras": {e: sorted(n for x in xs for m in [NAME.match(x)] if m for n in [m.group(1).lower()] if n in pip_of)
                       for e, xs in sorted(proj["extras"].items())},
            # an extra's third-party requirements (a driver), which plan() adds when the extra is asked for
            "extra_requires": {e: sorted(x for x in xs for m in [NAME.match(x)] if not (m and m.group(1).lower() in pip_of))
                               for e, xs in sorted(proj["extras"].items()) if any(
                                   not (m and m.group(1).lower() in pip_of) for x in xs for m in [NAME.match(x)])}}
    return dict(sorted(out.items()))


def catalog_text(cat: dict, owners: dict) -> str:
    return json.dumps({"generated_by": "python3 skills/lfc-packages/scripts/packages.py write", "packages": cat,
                       "owners": owners}, indent=1) + "\n"


def owners_map(root: Path) -> dict:
    """{concern: {"match": regex, "owners": [module], "why": text}} from layers.yaml's owners:."""
    out = {}
    for name, spec in (layers_doc(root).get("owners") or {}).items():
        own = spec.get("owners") or []
        out[name] = {"match": spec.get("match", ""), "owners": own if isinstance(own, list) else [own],
                     "why": spec.get("why", "")}
    return out


LAYER_ORDER = ["common", "contract", "shape", "sources", "lakeflow", "builders"]


def docs_text(cat: dict, owner: dict, root: Path) -> str:
    """docs/packages.md: every skill's package, by layer, with the one sentence of its pyproject."""
    unpackaged = sorted({s for s in owner.values()} - {p["skill"] for p in cat.values()})
    rows = sorted(cat.items(), key=lambda kv: (LAYER_ORDER.index(kv[1]["layer"]) if kv[1]["layer"] in LAYER_ORDER
                                               else len(LAYER_ORDER), kv[0]))
    lines = [
        "# Packages",
        "",
        "<!-- generated by `python3 skills/lfc-packages/scripts/packages.py write`: edit the pyprojects, not this page -->",
        "",
        "Each skill's Python is its own small pip package, so a notebook, a job, Genie Code or another repo installs",
        "only what it needs, the way a real deployment would. [lfc-packages](../skills/lfc-packages/SKILL.md) installs",
        "a package with the siblings it uses, all from one archive (a branch, tag or commit):",
        "",
        "```python",
        ('%pip install "lfc-packages @ https://github.com/rsleedbx/databricks-agent-skills-tests/archive/main.zip'
         '#subdirectory=skills/lfc-packages/scripts"'),
        "import lfc_packages",
        'lfc_packages.install(["lfc-log-silver"], ref="main")   # then dbutils.library.restartPython() in a notebook',
        "```",
        "",
        "| Layer | Skill | Import | pip name | Uses | What it is |",
        "|---|---|---|---|---|---|",
    ]
    for pip, p in rows:
        uses = ", ".join(p["uses"]) or "–"
        imports = ", ".join(f"`{i}`" for i in p["imports"])
        lines.append(f"| {p['layer']} | [{p['skill']}](../skills/{p['skill']}/SKILL.md) | {imports} | {pip} | {uses} "
                     f"| {p['description']} |")
    if unpackaged:
        lines += ["", "Run from a checkout only (no pyproject yet): " +
                  ", ".join(f"[{s}](../skills/{s}/SKILL.md)" for s in unpackaged) + "."]
    return "\n".join(lines) + "\n"


def write(root: Path) -> list:
    """Regenerate catalog.json and docs/packages.md; the paths that changed."""
    cat = build_catalog(root)
    changed = []
    for rel, text in ((CATALOG, catalog_text(cat, owners_map(root))), (DOCS, docs_text(cat, packages(root), root))):
        p = root / rel
        if not p.is_file() or p.read_text() != text:
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(text)
            changed.append(rel)
    return changed
