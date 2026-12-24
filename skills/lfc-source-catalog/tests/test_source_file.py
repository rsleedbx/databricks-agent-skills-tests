"""lfc_source_catalog.source_file on a fake client: the catalog read where the database runs (introspect's three
queries, each run as plain SQL, not remote_query), kept as one JSON file, and its documents the same as introspect's
through a connection for the same rows, also with every value as text (a client's output). Offline.

    uv run --no-project --with pyyaml --with sqlglot python -m unittest skills/lfc-source-catalog/tests/test_source_file.py
"""
import datetime
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_source_catalog import source_file  # noqa: E402
from lfc_source_catalog.introspect import introspect  # noqa: E402
from test_introspect import COLS, KEYS, SIZES, Fake  # noqa: E402

AT = datetime.datetime(2026, 12, 24, 12, 0, tzinfo=datetime.timezone.utc)


def as_dicts(rows, text=False):   # a client's rows: {column: value} in the query's column order
    return [dict((f"c{i}", (None if v is None else str(v) if text else v)) for i, v in enumerate(r)) for r in rows]


class Client:
    """The engine's own client: each query's text in, its rows out."""

    def __init__(self, text=False, refuse_size=False):
        self.seen, self.text, self.refuse_size = [], text, refuse_size

    def __call__(self, q):
        self.seen.append(q)
        if "information_schema.columns" in q:
            return as_dicts(COLS, self.text)
        if "pg_constraint" in q:
            return as_dicts(KEYS, self.text)
        if self.refuse_size and "tenant_span_stats" in q:
            raise RuntimeError("ERROR: user lfc does not have VIEWACTIVITY privilege")
        return [{k: (None if v is None else str(v) if self.text else v) for k, v in r.items()} for r in SIZES]


class SourceFile(unittest.TestCase):
    def test_three_plain_queries_no_connection(self):
        c = Client()
        doc = source_file.read(c, "postgres", "db1", "app", now=AT)
        self.assertEqual(len(c.seen), 3)
        self.assertFalse(any("remote_query" in q for q in c.seen))
        self.assertEqual((doc["engine"], doc["database"], doc["schema"], doc["read_at"]),
                         ("postgres", "db1", "app", "2026-12-24T12:00:00Z"))

    def test_documents_are_introspect_s_through_a_connection(self):
        want = introspect(Fake(), "conn1", "postgres", database="db1", schema="app", via="remote_query")
        for text in (False, True):   # a client prints every value as text: the same documents
            doc = source_file.loads(source_file.dumps(source_file.read(Client(text), "postgres", "db1", "app")))
            self.assertEqual(source_file.documents(doc), want)

    def test_a_refused_size_view_falls_back_as_through_a_connection(self):
        from lfc_source_catalog import catalog
        catalog._REFUSED_SIZE.discard(("", "cockroachdb"))
        c = Client(refuse_size=True)
        doc = source_file.read(c, "cockroachdb", "db1", "app")   # its span stats refused, then its catalog query
        self.assertEqual(len(c.seen), 4)   # the size query refused, then the catalog one
        self.assertTrue(doc["sizes"])

    def test_not_a_catalog_file(self):
        with self.assertRaises(ValueError):
            source_file.loads('{"format": 99, "engine": "postgres"}')
        with self.assertRaises(ValueError):
            source_file.read(Client(), "db2", "d", "s")


if __name__ == "__main__":
    unittest.main()
