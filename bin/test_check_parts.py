"""bin/test_check_parts.py: bin/check_parts.py on a fixture tree (python3 -m unittest -q bin/test_check_parts.py): the
parts, the applier, the routes, the applier's calls, and the --changed diff with and without the Applier-change trailer
(a real git repo in a temp dir)."""
from __future__ import annotations

import importlib.util
import subprocess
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

# the applier is pkg.merge (its step is the one entry); the gateway and debezium routes are pkg.gw and pkg.zb
ROUTED = """\
applier:
  - pkg.merge
applier_entries:
  - pkg.merge.step
routes:
  gateway:
    - pkg.gw
  debezium_zerobus:
    - pkg.zb
"""

BASE = {"skills/a/scripts/pkg/__init__.py": "", "skills/a/scripts/pkg/spec.py": "",
        "skills/a/scripts/pkg/hot.py": "from . import spec\n", "skills/a/scripts/pkg/merge.py": "def step():\n    pass\n",
        "skills/a/scripts/pkg/apply.py": "from pkg import merge, hot\nfrom gwc import task\n",
        "skills/a/scripts/pkg/lib.py": "", "skills/a/scripts/pkg/gw.py": "", "skills/a/scripts/pkg/zb.py": "", "skills/a/scripts/pkg/ic.py": "",
        "skills/b/scripts/gwc/__init__.py": "",
        "skills/b/scripts/gwc/task.py": "from pkg import apply\n"}


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                          capture_output=True, text=True, check=True).stdout


class CheckParts(unittest.TestCase):
    def tree(self, files: dict, baseline: str = "", extra: str = "") -> Path:
        """A fixture repo tree: the parts, the routes (extra YAML appended), the baseline, the modules in BASE + files."""
        root = Path(tempfile.mkdtemp())
        (root / "skills/lfc-flowthrough").mkdir(parents=True)
        (root / cp.PARTS).write_text(PARTS + extra)
        if baseline:
            (root / cp.BASELINE).write_text(baseline)
        for p, text in {**BASE, **files}.items():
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

    def test_the_applier_reaches_no_route_directly_or_through_a_library(self):
        root = self.tree({"skills/a/scripts/pkg/merge.py": "def step():\n    from pkg import zb\n"}, extra=ROUTED)
        problems, lines = cp.check(root)
        self.assertIn("applier pkg.merge -> pkg.zb", lines)
        self.assertTrue(any("applier module pkg.merge imports pkg.zb, a route's module" in p for p in problems))
        root = self.tree({"skills/a/scripts/pkg/merge.py": "from pkg import lib\ndef step():\n    pass\n",
                          "skills/a/scripts/pkg/lib.py": "from pkg import gw\n"}, extra=ROUTED)
        problems, lines = cp.check(root)
        self.assertEqual(lines, ["applier pkg.merge -> pkg.gw"])
        self.assertIn("(through pkg.lib)", problems[0])

    def test_a_route_reaches_no_other_route(self):
        root = self.tree({"skills/a/scripts/pkg/gw.py": "from pkg import zb\n"}, extra=ROUTED)
        self.assertIn("route gateway pkg.gw -> pkg.zb", cp.check(root)[1])
        root = self.tree({"skills/a/scripts/pkg/zb.py": "from pkg import gw\n"}, extra=ROUTED)
        problems, lines = cp.check(root)
        self.assertEqual(lines, ["route debezium_zerobus pkg.zb -> pkg.gw"])
        self.assertTrue(any("route debezium_zerobus module pkg.zb imports pkg.gw, another route's module" in p
                            for p in problems))

    def test_a_module_in_two_routes_reaches_only_modules_of_both(self):
        extra = "routes:\n  gateway:\n    - pkg.gw\n  integrated_cdc:\n    - pkg.gw\n    - pkg.ic\n"
        ok = self.tree({"skills/a/scripts/pkg/ic.py": "from pkg import gw\n"}, extra=extra)
        self.assertEqual(cp.check(ok)[1], [])
        bad = self.tree({"skills/a/scripts/pkg/gw.py": "from pkg import ic\n"}, extra=extra)
        self.assertEqual(cp.check(bad)[1], ["route gateway+integrated_cdc pkg.gw -> pkg.ic"])

    def test_a_module_is_in_a_part_or_a_route_not_both_and_route_entries_must_exist(self):
        problems = cp.check(self.tree({}, extra="routes:\n  gateway:\n    - pkg.hot\n    - pkg.none\n"))[0]
        self.assertTrue(any("skills/a/scripts/pkg/hot.py is in part hot and in route gateway" in p for p in problems))
        self.assertTrue(any("routes gateway: pkg.none names no module or file" in p for p in problems))

    def test_calls_of_an_applier_entry_are_found_through_the_import_alias(self):
        gw = ("from pkg import merge\nfrom pkg.merge import step as s\nimport pkg.merge as m\n"
              "def a():\n    merge.step()\ndef b():\n    s()\ndef c():\n    m.step()\ndef d():\n    step()\n")
        root = self.tree({"skills/a/scripts/pkg/gw.py": gw}, extra=ROUTED)
        problems, lines = cp.check(root)
        self.assertEqual(lines, ["call pkg.gw:a -> pkg.merge.step", "call pkg.gw:b -> pkg.merge.step",
                                 "call pkg.gw:c -> pkg.merge.step"])
        calls = [p for p in problems if "calls pkg.merge.step" in p]
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(p.startswith("skills/a/scripts/pkg/gw.py:") for p in calls))

    def test_a_call_in_the_applier_or_in_a_baseline_line_is_allowed(self):
        gw = "from pkg import merge\ndef a():\n    merge.step()\n"
        applier_calls = "def step():\n    pass\ndef run():\n    from pkg import merge\n    merge.step()\n"
        self.assertEqual(cp.check(self.tree({"skills/a/scripts/pkg/gw.py": gw}, extra=ROUTED,
                                            baseline="call pkg.gw:a -> pkg.merge.step\n"))[0], [])
        root = self.tree({"skills/a/scripts/pkg/merge.py": applier_calls}, extra=ROUTED)
        self.assertEqual(cp.check(root)[1], [])
        stale = self.tree({}, extra=ROUTED, baseline="call pkg.gw:a -> pkg.merge.step\n")
        self.assertTrue(any("stale, no such crossing: call pkg.gw:a" in p for p in cp.check(stale)[0]))

    def test_applier_entries_name_a_module_and_a_top_level_function(self):
        extra = ROUTED.replace("- pkg.merge.step", "- pkg.merge.nothere\n  - pkg.nomod.step")
        problems = cp.check(self.tree({}, extra=extra))[0]
        self.assertTrue(any("applier_entries: pkg.merge.nothere: pkg.merge has no top-level nothere" in p for p in problems))
        self.assertTrue(any("applier_entries: pkg.nomod.step names no module" in p for p in problems))

    def git_tree(self, files: dict) -> Path:
        root = self.tree(files, extra=ROUTED)
        git(root, "init", "-q")
        git(root, "add", "-A")
        git(root, "commit", "-q", "-m", "base")
        return root

    def test_a_diff_changing_a_route_and_the_applier_needs_the_trailer(self):
        root = self.git_tree({"skills/a/scripts/pkg/gw.py": "def a():\n    pass\n"})
        (root / "skills/a/scripts/pkg/gw.py").write_text("def a():\n    return 1\n")
        (root / "skills/a/scripts/pkg/merge.py").write_text("def step():\n    return 2\n")
        git(root, "commit", "-q", "-am", "gateway and applier")
        problems, _, route_of, applier = cp.analyse(root)
        self.assertEqual(problems, [])
        extra, note = cp.change_check(root, "HEAD~1", route_of, applier)
        self.assertEqual(note, "")
        self.assertEqual(len(extra), 1)
        self.assertIn("route gateway changed (skills/a/scripts/pkg/gw.py)", extra[0])
        self.assertIn("with the applier (skills/a/scripts/pkg/merge.py)", extra[0])
        self.assertIn("Applier-change:", extra[0])

        git(root, "commit", "-q", "--allow-empty", "-m", "same step for every route\n\nApplier-change: one step serves "
            "the gateway and debezium routes alike")
        self.assertEqual(cp.change_check(root, "HEAD~2", route_of, applier), ([], ""))

    def test_a_route_file_with_a_space_in_its_path_is_found_in_the_diff(self):
        gw = "skills/a/scripts/pkg/gw route.py"
        root = self.tree({gw: "def a():\n    pass\n"}, extra=ROUTED.replace("    - pkg.gw", f"    - {gw}"))
        git(root, "init", "-q")
        git(root, "add", "-A")
        git(root, "commit", "-q", "-m", "base")
        (root / gw).write_text("def a():\n    return 1\n")
        (root / "skills/a/scripts/pkg/merge.py").write_text("def step():\n    return 2\n")
        git(root, "commit", "-q", "-am", "route and applier")
        _, _, route_of, applier = cp.analyse(root)
        extra, _ = cp.change_check(root, "HEAD~1", route_of, applier)
        self.assertEqual(len(extra), 1)
        self.assertIn(f"route gateway changed ({gw})", extra[0])

    def test_a_diff_touching_only_a_route_or_only_the_applier_passes_and_no_base_is_skipped(self):
        root = self.git_tree({"skills/a/scripts/pkg/gw.py": "def a():\n    pass\n"})
        (root / "skills/a/scripts/pkg/gw.py").write_text("def a():\n    return 1\n")
        git(root, "commit", "-q", "-am", "gateway only")
        _, _, route_of, applier = cp.analyse(root)
        self.assertEqual(cp.change_check(root, "HEAD~1", route_of, applier), ([], ""))
        extra, note = cp.change_check(root, "no-such-base", route_of, applier)
        self.assertEqual(extra, [])
        self.assertIn("skipped", note)


if __name__ == "__main__":
    unittest.main()
