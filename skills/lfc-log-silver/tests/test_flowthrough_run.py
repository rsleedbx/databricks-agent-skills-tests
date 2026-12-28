"""lfc_log_silver.flowthrough_run offline: inline YAML saved to its silver schema's flowthrough volume (schema and
volume created, the old file kept under a UTC-time name), a saved path planned, and the bad inputs refused.

    python3 -m unittest skills/lfc-log-silver/tests/test_flowthrough_run.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_flowthrough_plan import BASE, Rec, cfg  # noqa: E402  (also puts the skills' scripts on sys.path)

import yaml  # noqa: E402
from lfc_log_silver import flowthrough_run as fr  # noqa: E402

PATH = "/Volumes/main/silver/flowthrough/flowthrough.yaml"
NOW = 1798400000.0   # 2026-12-27T19:33:20Z


class Files:
    def __init__(self, files=None):
        self.files = dict(files or {})

    def read(self, path):
        return self.files.get(path)

    def write(self, path, text):
        self.files[path] = text


def session():
    return Rec([(r"^DESCRIBE CONNECTION", [("Type", "SQLSERVER"), ("Options", "applicationIntent -> ReadOnly")]),
                (r"^SHOW SCHEMAS", [("silver",)])])


class Run(unittest.TestCase):
    def test_inline_yaml_is_saved_then_planned(self):
        text = yaml.safe_dump(BASE)
        f, s = Files({PATH: "old: 1\n"}), session()
        out = fr.run("plan", yaml=text, session=s, files=f, now=NOW)
        self.assertEqual(out["yaml_path"], PATH)
        self.assertEqual(f.files[PATH], text)
        self.assertEqual(out["saved"]["backup"], "/Volumes/main/silver/flowthrough/flowthrough.20261227T193320Z.yaml")
        self.assertEqual(f.files[out["saved"]["backup"]], "old: 1\n")
        made = [t for t, _ in s.seen if t.startswith("CREATE")]
        self.assertEqual(len(made), 2)
        self.assertIn("CREATE SCHEMA IF NOT EXISTS `main`.`silver`", made[0])
        self.assertIn("CREATE VOLUME IF NOT EXISTS `main`.`silver`.`flowthrough`", made[1])
        self.assertIn("summary", out)
        self.assertIsInstance(out["failed"], int)

    def test_same_text_keeps_no_backup(self):
        text = yaml.safe_dump(BASE)
        out = fr.run("plan", yaml=text, session=session(), files=Files({PATH: text}), now=NOW)
        self.assertEqual(out["saved"]["backup"], "")

    def test_saved_path_is_planned_without_writing(self):
        f, s = Files({PATH: yaml.safe_dump(BASE)}), session()
        out = fr.run("plan", yaml_path=PATH, session=s, files=f)
        self.assertIsNone(out["saved"])
        self.assertEqual(list(f.files), [PATH])
        for text, _ in s.seen:
            self.assertRegex(text, r"^\s*(SELECT|SHOW|DESCRIBE)\b")

    def test_refuses(self):
        f = Files({PATH: yaml.safe_dump(BASE)})
        for kw in ({"action": "apply", "yaml_path": PATH}, {"yaml_path": ""}, {"yaml_path": PATH, "yaml": "x: 1"},
                   {"yaml_path": "/Volumes/main/silver/other/x.yaml"}, {"yaml_path": "/tmp/flowthrough.yaml"}):
            with self.assertRaises(ValueError, msg=kw):
                fr.run(session=session(), files=f, **kw)
        with self.assertRaises(FileNotFoundError):
            fr.run(yaml_path="/Volumes/main/none/flowthrough/flowthrough.yaml", session=session(), files=f)
        with self.assertRaises(ValueError):
            fr.run(yaml=yaml.safe_dump(cfg(silver__schema="a/b")), session=session(), files=f)


if __name__ == "__main__":
    unittest.main()
