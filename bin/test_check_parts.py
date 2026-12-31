"""bin/test_check_parts.py: bin/check_parts.py on a fixture tree (python3 -m unittest -q bin/test_check_parts.py)."""
from __future__ import annotations

import importlib.util
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("check_parts", HERE / "check_parts.py")
cp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cp)

PARTS = """\
parts:
  spec:
    - pkg.spec
  hot:
    - pkg.hot
  merge:
    - pkg.merge
  test:
    - gwc
  compose:
    - pkg.apply
"""


class CheckParts(unittest.TestCase):
    def tree(self, files: dict, baseline: str = "") -> Path:
        root = Path(tempfile.mkdtemp())
        (root / "skills/lfc-flowthrough").mkdir(parents=True)
        (root / cp.PARTS).write_text(PARTS)
        if baseline:
            (root / cp.BASELINE).write_text(baseline)
        base = {"skills/a/scripts/pkg/__init__.py": "", "skills/a/scripts/pkg/spec.py": "",
                "skills/a/scripts/pkg/hot.py": "from . import spec\n", "skills/a/scripts/pkg/merge.py": "",
                "skills/a/scripts/pkg/apply.py": "from pkg import merge, hot\nfrom gwc import task\n",
                "skills/a/scripts/pkg/lib.py": "", "skills/b/scripts/gwc/__init__.py": "",
                "skills/b/scripts/gwc/task.py": "from pkg import apply\n", **files}
        for p, text in base.items():
            (root / p).parent.mkdir(parents=True, exist_ok=True)
            (root / p).write_text(text)
        return root

    def test_earlier_parts_and_compose_are_allowed(self):
        self.assertEqual(cp.check(self.tree({}))[0], [])

    def test_a_later_part_fails_also_through_a_library_and_a_function_import(self):
        root = self.tree({"skills/a/scripts/pkg/lib.py": "def f():\n    from pkg import merge\n",
                          "skills/a/scripts/pkg/hot.py": "from .lib import f\n"})
        problems, lines = cp.check(root)
        self.assertEqual(lines, ["hot pkg.hot -> pkg.merge"])
        self.assertIn("(through pkg.lib)", problems[0])

    def test_strict_parts_cannot_be_baselined_others_can_and_stale_lines_fail(self):
        root = self.tree({"skills/a/scripts/pkg/spec.py": "import pkg.hot\n",
                          "skills/a/scripts/pkg/merge.py": "from gwc import task\n"},
                         baseline="spec pkg.spec -> pkg.hot\nmerge pkg.merge -> gwc.task\nmerge pkg.merge -> gwc\n")
        problems = cp.check(root)[0]
        self.assertTrue(any("spec module pkg.spec imports pkg.hot" in p for p in problems))
        self.assertFalse(any("merge module" in p for p in problems))
        self.assertTrue(any("stale, no such crossing: merge pkg.merge -> gwc" in p for p in problems))

    def test_only_test_and_compose_import_compose_and_entries_must_exist(self):
        root = self.tree({"skills/a/scripts/pkg/merge.py": "from pkg import apply\n"})
        with open(root / cp.PARTS, "a") as f:
            f.write("    - skills/none.py\n")
        problems = cp.check(root)[0]
        self.assertTrue(any("merge module pkg.merge imports pkg.apply" in p for p in problems))
        self.assertTrue(any("skills/none.py names no module or file" in p for p in problems))


if __name__ == "__main__":
    unittest.main()
