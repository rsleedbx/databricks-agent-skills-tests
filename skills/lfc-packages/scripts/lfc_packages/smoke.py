"""smoke(names): the installed packages import, every module, from site-packages, and their data files are there.

In a notebook or job, after install(): smoke(["lfc-log-silver"]). On a laptop, clean(names, root) gives each package
a venv of its own with only its closure installed from the checkout, and runs smoke there: an import a pyproject
forgot, or a file left out of package-data, fails there and not in a checkout where everything is on the path.
"""
from __future__ import annotations

import ast
import importlib
import importlib.util
import pkgutil
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from .core import catalog, closure, plan, resolve

SKIP = ("__main__",)   # a module that runs a command when imported


# what a Databricks notebook, job or pipeline provides, not a pip dependency: imported by code that runs only there
RUNTIME = {"pyspark", "dlt", "delta", "IPython", "py4j"}


def _guarded(tree) -> set:
    """The import nodes inside a try whose handler catches ImportError (an optional dependency)."""
    out = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Try) and any(
                h.type is None or any(isinstance(x, ast.Name) and x.id in ("ImportError", "ModuleNotFoundError")
                                      for x in ast.walk(h.type)) for h in n.handlers):
            out |= {id(m) for s in n.body for m in ast.walk(s) if isinstance(m, (ast.Import, ast.ImportFrom))}
    return out


def all_imports(path: str) -> list:
    """Every top-level name the module imports, at any depth (a function's import runs only when it is called),
    except optional ones (try/except ImportError), relative ones and the runtime's."""
    return sorted({m.split(".")[0] for m, _ in module_imports(path, "")} - RUNTIME)


def _package(path: str, module: str) -> str:
    """The package a file's relative imports are resolved from (its module, or its parent for a plain module)."""
    return module if Path(path).name == "__init__.py" else module.rpartition(".")[0]


def _from_module(n, pkg: str) -> str:
    """The dotted module an ImportFrom names, a relative one resolved from the package pkg ("" for `from . import x`
    outside any package)."""
    base = n.module or ""
    if n.level:
        up = pkg.split(".")[:len(pkg.split(".")) - (n.level - 1)] if pkg else []
        base = ".".join(up + ([base] if base else []))
    return base


def module_imports(path: str, module: str, known=None) -> list:
    """Every module the file imports, at any depth, as full dotted names (relative imports resolved from module, the
    file's own dotted name; `from pkg import name` is pkg.name when known holds it as a module), except optional ones
    (try/except ImportError); module "" leaves relative imports out: [(imported module, line)]."""
    try:
        tree = ast.parse(Path(path).read_text())
    except (OSError, SyntaxError, UnicodeDecodeError):
        return []
    known = known or set()
    pkg = _package(path, module)
    skip, out = _guarded(tree), []
    for n in ast.walk(tree):
        if id(n) in skip:
            continue
        if isinstance(n, ast.Import):
            out += [(a.name, n.lineno) for a in n.names]
        elif isinstance(n, ast.ImportFrom):
            if n.level and not module:
                continue
            base = _from_module(n, pkg)
            for a in n.names:
                sub = f"{base}.{a.name}" if base else a.name
                out.append((sub if sub in known else base, n.lineno))
    return [(m, ln) for m, ln in out if m]


def module_aliases(path: str, module: str) -> dict:
    """{the name an import binds in the file: the dotted name it stands for}, every import at any depth (relative ones
    resolved as module_imports does; relative imports out when module is ""). `from pkg import x` binds x to pkg.x (a
    module or a name in it), `import a.b as c` binds c to a.b, `import a.b` binds a to a. A name bound twice keeps the
    last binding. Empty for a file that doesn't parse."""
    try:
        tree = ast.parse(Path(path).read_text())
    except (OSError, SyntaxError, UnicodeDecodeError):
        return {}
    pkg, out = _package(path, module), {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            for a in n.names:
                out[a.asname or a.name.split(".")[0]] = a.name if a.asname else a.name.split(".")[0]
        elif isinstance(n, ast.ImportFrom):
            if n.level and not module:
                continue
            base = _from_module(n, pkg)
            for a in n.names:
                out[a.asname or a.name] = f"{base}.{a.name}" if base else a.name
    return out


def missing(path: str) -> list:
    """The names all_imports(path) finds neither installed nor beside the module (a script's own folder)."""
    here = Path(path).parent
    return [n for n in all_imports(path) if importlib.util.find_spec(n) is None
            and not (here / f"{n}.py").is_file() and not (here / n).is_dir()]


def script_imports(path: str) -> list | None:
    """A module that is a script (it parses its command line at top level, outside if __name__ == "__main__", the
    way statschema.tools runs ddl.py with runpy): the top-level names it imports. None for a module to import."""
    try:
        tree = ast.parse(Path(path).read_text())
    except (OSError, SyntaxError, UnicodeDecodeError):
        return None
    top = [s for s in tree.body if not isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.If))]
    parses = any(isinstance(n, ast.Attribute) and n.attr == "parse_args" for s in top for n in ast.walk(s))
    if not parses:
        return None
    names = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            names |= {a.name.split(".")[0] for a in n.names}
        elif isinstance(n, ast.ImportFrom) and n.level == 0 and n.module:
            names.add(n.module.split(".")[0])
    return sorted(names)


def smoke(names, cat: dict | None = None) -> list:
    """[problem lines] for the named packages and the siblings they use (empty when all is well)."""
    cat = catalog() if cat is None else cat
    problems = []
    for pip in closure(names, cat):
        p = cat[pip]
        for top in p["imports"]:
            try:
                mod = importlib.import_module(top)
            except Exception as e:  # noqa: BLE001  (any failure to import is the finding)
                problems.append(f"{pip}: import {top}: {type(e).__name__}: {e}")
                continue
            where = Path(mod.__file__).resolve().parent
            problems += [f"{pip}: {top} imports {n}, which isn't installed" for n in missing(mod.__file__)]
            if "site-packages" not in where.parts and "dist-packages" not in where.parts:
                problems.append(f"{pip}: {top} imports from {where}, not an installed copy")
            for info in pkgutil.walk_packages(mod.__path__, top + ".", onerror=lambda n, pip=pip, problems=problems: problems.append(
                    f"{pip}: import {n}: failed")):
                if info.name.rsplit(".", 1)[-1] in SKIP:
                    continue
                spec = importlib.util.find_spec(info.name)
                origin = spec.origin if spec and spec.origin and spec.origin.endswith(".py") else None
                if origin:   # every import in it, at any depth, is there
                    problems += [f"{pip}: {info.name} imports {n}, which isn't installed" for n in missing(origin)]
                if origin and script_imports(origin) is not None:   # a script: not run
                    continue
                try:
                    importlib.import_module(info.name)
                except Exception as e:  # noqa: BLE001
                    problems.append(f"{pip}: import {info.name}: {type(e).__name__}: {e}")
        for sub, globs in p["package_data"].items():
            try:
                m = importlib.import_module(sub)   # a data folder without __init__.py: a namespace package
                base = Path(m.__file__).parent if getattr(m, "__file__", None) else Path(next(iter(m.__path__)))
            except Exception as e:  # noqa: BLE001
                problems.append(f"{pip}: package-data {sub}: {type(e).__name__}: {e}")
                continue
            for g in globs:
                if not any(base.glob(g)):
                    problems.append(f"{pip}: package-data {sub}/{g}: no file installed")
    return problems


def clean(names, root: Path, keep: bool = False) -> dict:
    """{pip name: [problem lines]}: each named package (each of the repo's, by default) in a venv of its own, its
    closure installed from the checkout at root, then smoke() run in that venv."""
    cat = catalog()
    targets = [resolve(n, cat) for n in names] if names else sorted(cat)
    uv = shutil.which("uv")
    out = {}
    for pip in targets:
        d = Path(tempfile.mkdtemp(prefix=f"smoke-{pip}-"))
        py = d / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
        try:
            if uv:
                subprocess.run([uv, "venv", "-q", "--python", sys.executable, str(d)], check=True)
                pip_cmd = [uv, "pip", "install", "-q", "--python", str(py)]
            else:
                subprocess.run([sys.executable, "-m", "venv", str(d)], check=True)
                pip_cmd = [str(py), "-m", "pip", "install", "-q", "--disable-pip-version-check"]
            reqs = plan([pip], local=root, cat=cat) + plan(["lfc-packages"], local=root, cat=cat)
            r = subprocess.run(pip_cmd + list(dict.fromkeys(reqs)), capture_output=True, text=True, check=False)
            if r.returncode:
                out[pip] = [f"{pip}: install failed: {(r.stderr or r.stdout).strip().splitlines()[-1:]}"]
                continue
            code = ("import sys, lfc_packages; p = lfc_packages.smoke([sys.argv[1]]); "
                    "print(*p, sep='\\n'); sys.exit(1 if p else 0)")
            r = subprocess.run([str(py), "-I", "-c", code, pip], capture_output=True, text=True, cwd=d, check=False)
            out[pip] = [x for x in (r.stdout + r.stderr).splitlines() if x.strip()] if r.returncode else []
        finally:
            if not keep:
                shutil.rmtree(d, ignore_errors=True)
    return out
