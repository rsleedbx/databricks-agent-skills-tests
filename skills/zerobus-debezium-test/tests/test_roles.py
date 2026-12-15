"""zerobus_debezium's module kinds (its __init__: ROUTE and TEST): every module is one of them, and a route module
imports no test module, at the top or inside a function. Reads the source only (no imports run).

    python3 -m unittest skills/zerobus-debezium-test/tests/test_roles.py
"""
import ast
import os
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


if __name__ == "__main__":
    unittest.main()
