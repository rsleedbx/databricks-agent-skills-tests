"""bin/test_check_packages.py: bin/check_packages.py on a fixture tree (python3 -m unittest -q bin/test_check_packages.py)."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_packages as cp  # noqa: E402


def tree(files: dict) -> Path:
    root = Path(tempfile.mkdtemp())
    for rel, text in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    return root


def pyproject(name: str, deps: list[str]) -> str:
    return f'[project]\nname = "{name}"\nversion = "0.1.0"\ndependencies = [{", ".join(deps)}]\n'


BASE = {
    "skills/a/scripts/pa/__init__.py": "",
    "skills/a/scripts/pyproject.toml": pyproject("a", []),
    "skills/b/scripts/pb/__init__.py": "",
    "skills/b/scripts/pb/x.py": "from pa import y\n",
    "skills/b/scripts/run.py": "import pc\n",   # a script beside the package: not checked
}


class Packages(unittest.TestCase):
    def problems(self, extra: dict) -> list:
        return cp.check(tree({**BASE, **extra}))[1]

    def test_declared_by_bare_name(self):
        ok = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"a"', '"pyyaml>=6"'])}
        self.assertEqual(self.problems(ok), [])
        pinned = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"a @ https://example.com/main.zip#subdirectory=x"'])}
        got = self.problems(pinned)
        self.assertEqual(len(got), 1)
        self.assertIn('the bare name "a"', got[0])   # a pin: another branch's install would get main's a
        self.assertIn("declared: b imports a", self.problems({"skills/b/scripts/pyproject.toml": pyproject("b", [])})[0])

    def test_multiline_dependencies_with_brackets(self):
        text = '[project]\nname = "b"\ndependencies = [\n  "psycopg[binary]>=3.2",\n  "a",\n]\n\n[tool.x]\nname = "no"\n'
        self.assertEqual(cp.read_project(text), ("b", ["psycopg[binary]>=3.2", "a"]))

    def test_unpackaged_dependency_and_cycle(self):
        files = {"skills/b/scripts/pyproject.toml": pyproject("b", ['"c"']),
                 "skills/b/scripts/pb/z.py": "import pc.w\n",
                 "skills/c/scripts/pc/__init__.py": "", "skills/c/scripts/pc/w.py": "import pb\n",
                 "skills/a/scripts/pyproject.toml": pyproject("a", [])}
        got = self.problems(files)
        self.assertTrue(any("imports c" in p and "no scripts/pyproject.toml" in p for p in got), got)
        self.assertIn("acyclic: b -> c -> b: move the shared code down to one skill the others import",
                      [p.split(": ", 1)[0] + ": " + p.split(": ", 1)[1] for p in got if p.startswith("acyclic")])

    def test_root_pyproject_and_reads_outside(self):
        files = {"skills/b/pyproject.toml": pyproject("b", ['"a"']),
                 "skills/b/scripts/pb/data.py": 'F = os.path.join(os.path.dirname(__file__), "..", "x.json")\n'
                                                'sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "a"))\n'}
        got = self.problems(files)
        self.assertEqual(len(got), 1)              # the sys.path fallback is allowed, the read isn't
        self.assertTrue(got[0].startswith("inside: skills/b/scripts/pb/data.py:1 "))


if __name__ == "__main__":
    unittest.main()
