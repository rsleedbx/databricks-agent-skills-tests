"""lfc_change_source.engine offline: a result past INLINE's limit read again as EXTERNAL_LINKS, its chunks' links
fetched and their rows typed as an inline result's.

    python3 -m unittest skills/lfc-change-source/tests/test_engine.py
"""
import json
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from lfc_change_source import engine  # noqa: E402

COLS = {"manifest": {"schema": {"columns": [{"name": "n", "type_name": "INT"}, {"name": "s", "type_name": "STRING"}]}}}


class Api:
    """The statement API as the warehouse sees it: INLINE fails past its limit; EXTERNAL_LINKS gives two chunks."""
    def __init__(self):
        self.bodies, self.gets = [], []

    def post(self, path, body):
        self.bodies.append(body)
        if body["disposition"] == "INLINE":
            return {"statement_id": "a", "status": {"state": "FAILED", "error": {
                "error_code": "BAD_REQUEST", "message": "Inline byte limit exceeded: 26214400"}}}
        return {"statement_id": "b", "status": {"state": "SUCCEEDED"}, **COLS,
                "result": {"external_links": [{"external_link": "https://x/0", "chunk_index": 0, "next_chunk_index": 1}]}}

    def get(self, path):
        self.gets.append(path)
        n = int(path.rsplit("/", 1)[1])   # the API's shape: each link names the next chunk
        return {"external_links": [{"external_link": f"https://x/{n}", "chunk_index": n,
                                    **({"next_chunk_index": n + 1} if n < 2 else {})}]}


def warehouse(api):
    wh = engine.Warehouse.__new__(engine.Warehouse)   # no sign-in: the API is the fake's
    wh.api, wh.id, wh.poll_s = api, "w", 0
    return wh


class ExternalLinks(unittest.TestCase):
    def test_too_big_inline_is_read_as_links(self):
        api = Api()
        wh = warehouse(api)
        pages = {"https://x/0": [["1", "a"]], "https://x/1": [["2", None]], "https://x/2": [["3", "c"]]}
        with mock.patch("urllib.request.urlopen", lambda url, timeout: mock.Mock(read=lambda: json.dumps(pages[url]))):
            rows = wh.sql("SELECT n, s FROM t").collect()
        self.assertEqual([b["disposition"] for b in api.bodies], ["INLINE", "EXTERNAL_LINKS"])
        self.assertEqual([tuple(r) for r in rows], [(1, "a"), (2, None), (3, "c")])
        self.assertEqual(rows[1].n, 2)
        self.assertEqual(api.gets, ["/api/2.0/sql/statements/b/result/chunks/1", "/api/2.0/sql/statements/b/result/chunks/2"])

    def test_other_failures_raise(self):
        api = Api()
        api.post = lambda path, body: {"statement_id": "a", "status": {"state": "FAILED", "error": {
            "error_code": "PARSE_SYNTAX_ERROR", "message": "near SELEC"}}}
        with self.assertRaises(RuntimeError):
            warehouse(api).sql("SELEC 1").collect()


if __name__ == "__main__":
    unittest.main()
