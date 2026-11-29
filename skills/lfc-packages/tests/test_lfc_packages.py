"""lfc_packages on fixture trees: plan and closure, and each check (python3 -m unittest -q skills/lfc-packages/tests/test_lfc_packages.py)."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from lfc_packages import check as ck  # noqa: E402
from lfc_packages import core, repo  # noqa: E402


def tree(files: dict) -> Path:
    root = Path(tempfile.mkdtemp())
    for rel, text in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    return root


def pyproject(name: str, deps: list, desc: str = "One sentence.") -> str:
    return f'[project]\nname = "{name}"\nversion = "0.1.0"\ndescription = "{desc}"\ndependencies = [{", ".join(deps)}]\n'


BASE = {
    "skills/a/scripts/pa/__init__.py": "",
    "skills/a/scripts/pyproject.toml": pyproject("a", []),
    "skills/b/scripts/pb/__init__.py": "",
    "skills/b/scripts/pb/x.py": "from pa import y\n",
    "skills/b/scripts/run.py": "import pc\n",   # a script beside the package: not checked
}


class Checks(unittest.TestCase):
    def problems(self, extra: dict) -> list:
        return ck.check(tree({**BASE, **extra}))[1]

    def test_declared_by_bare_name(self):
        ok = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"a"', '"pyyaml>=6"'])}
        self.assertEqual(self.problems(ok), [])
        pinned = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"a @ https://example.com/main.zip#subdirectory=x"'])}
        got = self.problems(pinned)
        self.assertEqual(len(got), 1)
        self.assertIn('the bare name "a"', got[0])   # a pin: another branch's install would get main's a
        self.assertIn("declared: b imports a", self.problems({"skills/b/scripts/pyproject.toml": pyproject("b", [])})[0])

    def test_multiline_dependencies_with_brackets_and_package_data(self):
        text = ('[project]\nname = "b"\ndescription = "d"\ndependencies = [\n  "psycopg[binary]>=3.2",\n  "a",\n]\n\n'
                '[tool.setuptools.package-data]\n"b._x" = ["*.sql", "y/*.json"]\n\n[tool.x]\nname = "no"\n')
        got = repo.read_project(text)
        self.assertEqual((got["name"], got["dependencies"]), ("b", ["psycopg[binary]>=3.2", "a"]))
        self.assertEqual(got["package_data"], {"b._x": ["*.sql", "y/*.json"]})

    def test_unpackaged_dependency_and_cycle(self):
        files = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"c"']),
                 "skills/b/scripts/pb/z.py": "import pc.w\n",
                 "skills/c/scripts/pc/__init__.py": "", "skills/c/scripts/pc/w.py": "import pb\n"}
        got = self.problems(files)
        self.assertTrue(any("imports c" in p and "no scripts/pyproject.toml" in p for p in got), got)
        self.assertIn("acyclic: b -> c -> b: move the shared code down to one skill the others import", got)

    def test_root_pyproject_reads_outside_and_notebooks(self):
        files = {"skills/b/pyproject.toml": pyproject("b", ['"a"']),
                 "skills/b/scripts/pb/data.py": 'F = os.path.join(os.path.dirname(__file__), "..", "x.json")\n'
                                                'sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "a"))\n',
                 # a notebook shipped as package-data: its imports run in a workspace, after its own install
                 "skills/b/scripts/pb/notebooks/n.py": "# Databricks notebook source\nimport pz\nimport pc\n"}
        got = self.problems(files)
        self.assertEqual(len(got), 1, got)              # the sys.path fallback is allowed, the read isn't
        self.assertTrue(got[0].startswith("inside: skills/b/scripts/pb/data.py:1 "))

    def test_described_in_one_sentence(self):
        got = self.problems({"skills/b/scripts/pyproject.toml": pyproject("b", ['"a"'], "Two. Sentences.")})
        self.assertEqual(len(got), 1)
        self.assertTrue(got[0].startswith("described: skills/b/scripts/pyproject.toml"))

    def test_closed_installers(self):
        files = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"a"']),
                 # a: no siblings, so its archive URL alone is a closed set; b's isn't
                 "skills/a/notebooks/one.py": '%pip install "https://x/main.zip#subdirectory=skills/a/scripts"\n',
                 "skills/b/SKILL.md": 'pip install "<archive>#subdirectory=skills/b/scripts"\n'}
        got = self.problems(files)
        self.assertEqual(len(got), 1, got)
        self.assertTrue(got[0].startswith("closed: skills/b/SKILL.md:1 installs b by its archive URL, without a"), got)

    def test_owners_and_baseline(self):
        layers = ("layers:\n  common:\n    may_use: []\n    skills:\n      - a\n      - b\n"
                  "owners:\n  pipelines-api:\n    match: /api/2\\.0/pipelines\n    owners: [pa.rest]\n    why: one place\n")
        files = {"layers.yaml": layers, "skills/b/scripts/pyproject.toml": pyproject("b", ['"a"']),
                 "skills/a/scripts/pa/rest.py": 'P = "/api/2.0/pipelines"\n',
                 "skills/b/scripts/run.py": 'requests.get("/api/2.0/pipelines/1")\n',
                 "skills/b/tests/test_x.py": 'P = "/api/2.0/pipelines"\n'}   # tests are left out
        got = self.problems(files)
        self.assertEqual(got, ["owners: skills/b/scripts/run.py does pipelines-api itself: call pa.rest (one place)"])
        self.assertEqual(self.problems({**files, "owners-baseline.txt": "# copies\npipelines-api: skills/b/scripts/run.py\n"}), [])
        stale = self.problems({**files, "owners-baseline.txt": "pipelines-api: skills/b/scripts/run.py\npipelines-api: gone.py\n"})
        self.assertEqual(len(stale), 1)
        self.assertIn("lists pipelines-api: gone.py, which no longer does it", stale[0])
        missing = layers.replace("[pa.rest]", "[pa.nothing]")
        self.assertIn("owners: pipelines-api's owner pa.nothing is no module in this repo",
                      self.problems({**files, "layers.yaml": missing}))


    def test_prose_is_no_copy(self):
        text = ('"""Calls /api/2.0/pipelines/<id>."""\n# GET /api/2.0/pipelines\n'
                'def f(api):\n    """Its doc: /api/2.0/pipelines."""\n    return api.get("/api/2.0/x")  # not /api/2.0/pipelines\n')
        self.assertNotIn("pipelines", ck.code_text(text))
        self.assertIn('api.get("/api/2.0/x")', ck.code_text(text))
        self.assertIn("/api/2.0/pipelines", ck.code_text('P = "/api/2.0/pipelines"  # a call\n'))   # code counts
        self.assertEqual(ck.code_text("def (:\n"), "def (:\n")                                     # unparsed: as is


CAT = {
    "x-rest": {"skill": "x-rest", "folder": "skills/x-rest/scripts", "imports": ["x_rest"], "uses": []},
    "x-source": {"skill": "x-source", "folder": "skills/x-source/scripts",
                          "imports": ["x_source"], "uses": ["x-rest"]},
    "x-model": {"skill": "x-model-skill", "folder": "skills/x-model-skill",
                       "imports": ["xmodel"], "uses": []},
    "x-routing": {"skill": "x-routing", "folder": "skills/x-routing/scripts", "imports": ["x_routing"],
                    "uses": ["x-source", "x-model"]},
}


class Plan(unittest.TestCase):
    def test_closure_in_dependency_order_by_any_name(self):
        self.assertEqual(core.closure(["x_routing"], CAT), ["x-rest", "x-source", "x-model", "x-routing"])
        self.assertEqual(core.closure(["x-model-skill", "x-source"], CAT),
                         ["x-model", "x-rest", "x-source"])
        with self.assertRaises(KeyError):
            core.resolve("nope", CAT)

    def test_plan_one_archive_named_or_urls(self):
        got = core.plan(["x-source"], ref="my/branch", cat=CAT)
        a = "https://github.com/rsleedbx/databricks-agent-skills-tests/archive/my/branch.zip"
        self.assertEqual(got, [f"x-rest @ {a}#subdirectory=skills/x-rest/scripts",
                               f"x-source @ {a}#subdirectory=skills/x-source/scripts"])
        self.assertEqual(core.plan(["x-model"], ref="https://h/x.zip", cat=CAT, urls=True),
                         ["https://h/x.zip#subdirectory=skills/x-model-skill"])   # an archive URL as it is
        local = core.plan(["x-rest"], local="/r", cat=CAT)
        self.assertEqual(local, ["x-rest @ file:///r/skills/x-rest/scripts"])

    def test_an_extra_adds_its_siblings(self):
        cat = {**CAT, "x-builder": {"skill": "x-builder", "folder": "skills/x-builder/scripts", "imports": ["x_builder"],
                                    "uses": ["x-rest"], "extras": {"source": ["x-routing"]}}}
        self.assertEqual(core.closure(["x-builder"], cat), ["x-rest", "x-builder"])
        self.assertEqual(core.closure(["x-builder[source]"], cat),
                         ["x-rest", "x-source", "x-model", "x-routing", "x-builder"])
        with self.assertRaises(KeyError):
            core.closure(["x-builder[nope]"], cat)

    def test_an_extras_drivers_are_planned(self):
        cat = {**CAT, "x-contract": {"skill": "x-contract", "folder": "skills/x-contract/scripts",
                                     "imports": ["x_contract"], "uses": [], "extras": {"mysql": [], "sqlserver": []},
                                     "extra_requires": {"mysql": ["pymysql"], "sqlserver": ["mssql-python"]}}}
        self.assertEqual(core.plan(["x-contract"], cat=cat)[1:], [])
        self.assertEqual(core.plan(["x-contract[mysql,sqlserver]"], cat=cat)[1:], ["pymysql", "mssql-python"])
        self.assertEqual(core.plan(["x-contract[mysql]"], cat=cat, urls=True)[1:], ["pymysql"])   # a bare URL too

    def test_cycle_refused(self):
        cyc = {**CAT, "x-rest": {**CAT["x-rest"], "uses": ["x-source"]}}
        with self.assertRaises(ValueError):
            core.closure(["x-rest"], cyc)

    def test_shipped_catalog_is_this_repo(self):
        cat = core.catalog()
        self.assertIn("lfc-packages", cat)
        self.assertEqual(cat["lfc-packages"]["uses"], [])   # stdlib only: it installs before anything else
        for pip, p in cat.items():
            self.assertTrue(set(p["uses"]) <= set(cat), pip)



class OwnersTable(unittest.TestCase):
    def test_the_installed_catalog_carries_layers_owners(self):
        """owners() is layers.yaml's owners: as written into catalog.json, for a repo with no checkout."""
        root = Path(__file__).resolve().parents[3]
        self.assertEqual(core.owners(), repo.owners_map(root))
        self.assertIn("statements-api", core.owners())

if __name__ == "__main__":
    unittest.main()
