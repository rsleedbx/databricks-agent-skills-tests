"""zerobus_debezium's module kinds (its __init__: ROUTE and TEST): every module is one of them, and a route module
imports no test module, at the top or inside a function. Reads the source only (no imports run).

    python3 -m unittest skills/zerobus-debezium-test/tests/test_roles.py
"""
import ast
import os
import re
import unittest

PKG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts", "zerobus_debezium")


def kinds() -> tuple:
    """(ROUTE, TEST) as the package's __init__ names them."""
    got = {}
    for n in ast.parse(open(os.path.join(PKG, "__init__.py")).read()).body:
        if isinstance(n, ast.Assign) and n.targets[0].id in ("ROUTE", "TEST"):
            got[n.targets[0].id] = set(ast.literal_eval(n.value))
    return got["ROUTE"], got["TEST"]


def modules() -> set:
    return {f[:-3] for f in os.listdir(PKG) if f.endswith(".py") and f != "__init__.py"}


def imports(module: str) -> set:
    """The package's modules that module imports."""
    out = set()
    for n in ast.walk(ast.parse(open(os.path.join(PKG, module + ".py")).read())):
        if isinstance(n, ast.ImportFrom) and n.module == "zerobus_debezium":
            out |= {a.name for a in n.names}
        elif isinstance(n, ast.ImportFrom) and (n.module or "").startswith("zerobus_debezium."):
            out.add(n.module.split(".")[1])
        elif isinstance(n, ast.Import):
            out |= {a.name.split(".")[1] for a in n.names if a.name.startswith("zerobus_debezium.")}
    return out & modules()


class Roles(unittest.TestCase):
    def test_every_module_has_one_kind(self):
        route, test = kinds()
        self.assertEqual(route & test, set())
        self.assertEqual(modules() - route - test, set(), "add it to ROUTE or TEST in zerobus_debezium/__init__.py")
        self.assertEqual((route | test) - modules(), set(), "listed, but no such module")

    def test_a_route_module_imports_no_test_module(self):
        route, test = kinds()
        bad = {m: sorted(imports(m) & test) for m in sorted(route) if imports(m) & test}
        self.assertEqual(bad, {}, "route modules importing test modules")


def bound(module: str) -> set:
    """The names a package module binds at its top level (defs, classes, assignments, imports)."""
    out = set()
    with open(os.path.join(PKG, module + ".py")) as f:
        body = ast.parse(f.read()).body
    for n in body:
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            out.add(n.name)
        elif isinstance(n, (ast.Assign, ast.AnnAssign)):
            for t in (n.targets if isinstance(n, ast.Assign) else [n.target]):
                out |= {x.id for x in ast.walk(t) if isinstance(x, ast.Name)}
        elif isinstance(n, (ast.Import, ast.ImportFrom)):
            out |= {(a.asname or a.name).split(".")[0] for a in n.names}
    return out


def test_files() -> list:
    tests = os.path.join(os.path.dirname(PKG), "..", "tests")
    return [os.path.join(tests, f) for f in sorted(os.listdir(tests)) if f.endswith(".py")]


def patched_names(path: str) -> set:
    """(module, name) pairs a test file reaches on a package module: patch.object(mod, "name"), patch.multiple(mod,
    name=...), getattr/setattr/hasattr(mod, "name"), mod.name = ..., and "zerobus_debezium.mod.name" strings."""
    with open(path) as f:
        tree = ast.parse(f.read())
    alias = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom) and n.module == "zerobus_debezium":
            alias |= {(a.asname or a.name): a.name for a in n.names if a.name in modules()}
        elif isinstance(n, ast.ImportFrom) and (n.module or "").startswith("zerobus_debezium."):
            alias |= {(a.asname or a.name): n.module.split(".")[1] for a in n.names if n.module.split(".")[1] in modules()}
    out = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "multiple" and n.args \
                and isinstance(n.args[0], ast.Name) and n.args[0].id in alias:
            out |= {(alias[n.args[0].id], k.arg) for k in n.keywords if k.arg}
        elif isinstance(n, ast.Call) and len(n.args) >= 2 and isinstance(n.args[0], ast.Name) \
                and n.args[0].id in alias and isinstance(n.args[1], ast.Constant) and isinstance(n.args[1].value, str) \
                and (n.func.attr if isinstance(n.func, ast.Attribute) else getattr(n.func, "id", "")) \
                in ("object", "getattr", "setattr", "hasattr"):
            out.add((alias[n.args[0].id], n.args[1].value))
        elif isinstance(n, (ast.Assign, ast.AugAssign)):
            for t in (n.targets if isinstance(n, ast.Assign) else [n.target]):
                if isinstance(t, ast.Attribute) and isinstance(t.value, ast.Name) and t.value.id in alias:
                    out.add((alias[t.value.id], t.attr))
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):
            m = re.fullmatch(r"zerobus_debezium\.(\w+)\.(\w+)", n.value)
            if m and m.group(1) in modules():
                out.add((m.group(1), m.group(2)))
    return out


class PatchTargets(unittest.TestCase):
    """A test that patches, sets or reads a package module's attribute must name one the module still binds: a move
    that leaves a stale target fails here, not as a silent no-op in the test."""

    def test_every_patched_name_exists(self):
        missing = {}
        for path in test_files():
            for mod, name in sorted(patched_names(path)):
                if name not in bound(mod):
                    missing.setdefault(os.path.basename(path), []).append(f"{mod}.{name}")
        self.assertEqual(missing, {}, "tests name attributes the module no longer binds")


if __name__ == "__main__":
    unittest.main()
