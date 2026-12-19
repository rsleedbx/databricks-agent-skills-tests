"""lfc_source_catalog.canonical.convert: a raw collector document (every field it reads: keys, unique, indexes,
defaults, generated columns, most common values, foreign keys with actions, a keyless table) -> the schema and stats
documents in tests/canonical/, as to-canonical.py wrote them before the conversion became a function.

    uv run --no-project --with pyyaml --with sqlglot python -m unittest skills/lfc-source-catalog/tests/test_canonical.py
"""
import json
import os
import sys
import unittest

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_source_catalog.canonical import convert, cut  # noqa: E402


class Convert(unittest.TestCase):
    def test_the_documents_are_as_before(self):
        d = os.path.join(HERE, "canonical")
        schema, stats = convert(json.load(open(os.path.join(d, "raw.json"))))
        self.assertEqual(schema, yaml.safe_load(open(os.path.join(d, "schema.yaml"))))
        self.assertEqual(stats, yaml.safe_load(open(os.path.join(d, "stats.yaml"))))

    def test_text_a_mysql_histogram_cut_short_is_not_known(self):
        v42 = "a:7:{s:9:" + "x" * 33
        self.assertIsNone(cut(v42, {"type": "string"}, "mysql"))                       # longtext: a prefix
        self.assertIsNone(cut(v42, {"type": "string", "length": 191}, "mysql"))
        self.assertEqual(cut(v42, {"type": "string", "length": 42}, "mysql"), v42)     # the column holds no more
        self.assertEqual(cut(v42, {"type": "string"}, "postgres"), v42)
        self.assertEqual(cut("Ann", {"type": "string"}, "mysql"), "Ann")


if __name__ == "__main__":
    unittest.main()
