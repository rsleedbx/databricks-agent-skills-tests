"""lfc_classic.catalog on a stub driver shell: the source catalog file read with CockroachDB's own client on the driver
(each catalog query in the database, its JSON output; NULL as None either way), a refused size view raised for
catalog.sizes' fallback, and the file put at its Volume path. Offline.

    uv run --no-project --with pyyaml --with sqlglot python -m unittest skills/lfc-source-classic/tests/test_classic_catalog.py
"""
import json
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
SK = os.path.join(HERE, "..", "..")
for p in ("lfc-source-classic", "lfc-rest", "lfc-change-source", "lfc-source-cloud-vm", "lfc-source-catalog",
          "lfc-statschema"):
    sys.path.insert(0, os.path.join(SK, p, "scripts"))
from lfc_classic import catalog, engines  # noqa: E402
from lfc_source_catalog import catalog as sizes_chain, source_file  # noqa: E402

COLS = [{"table_name": "orders", "ordinal_position": "1", "column_name": "o_id", "data_type": "bigint",
         "character_maximum_length": None, "numeric_precision": "64", "numeric_scale": "0",
         "datetime_precision": None, "is_nullable": "NO", "column_default": "NULL"}]
KEYS = [{"kind": "P", "table_name": "orders", "constraint_name": "orders_pkey", "column_name": "o_id",
         "ordinal_position": "1", "ref_table": None, "ref_column": None, "on_delete": None, "on_update": None}]
SIZES = [{"table_schema": "public", "table_name": "orders", "rows_est": "300", "row_bytes": "0", "lob_bytes": "0"}]


class Sh:
    """The driver's shell: each command's (rc, out, err), the client's JSON output."""

    def __init__(self, refuse=""):
        self.cmds, self.refuse = [], refuse

    def run(self, cmd, timeout_s=None, keep=20000):
        self.cmds.append(cmd)
        self.keep = keep
        if self.refuse and self.refuse in cmd:
            return 1, "", "ERROR: user root does not have VIEWACTIVITY privilege\n"
        rows = COLS if "information_schema.columns" in cmd else KEYS if "pg_constraint" in cmd else SIZES
        return 0, json.dumps(rows, indent=2, sort_keys=True) + "\n", ""   # its names sorted, as CockroachDB prints them


class Api:
    def __init__(self):
        self.files = {}

    def upload(self, path, data, overwrite=True):
        self.files[path] = data


class ClassicCatalog(unittest.TestCase):
    def test_rows_null_either_way(self):
        self.assertEqual(catalog.rows('[{"a": null, "b": "NULL", "c": "1"}]'), [{"a": None, "b": None, "c": "1"}])
        self.assertEqual(catalog.rows(""), [])

    def test_each_query_through_the_client_in_the_database(self):
        sh = Sh()
        doc = catalog.read(sh, engines.get("cockroachdb"), "tpcc", "public")
        self.assertEqual(len(sh.cmds), 3)
        self.assertTrue(all("cockroach sql --insecure" in c and "--database=tpcc" in c and "--format=json" in c
                            for c in sh.cmds))
        self.assertEqual(doc["columns"], [["orders", "1", "o_id", "bigint", None, "64", "0", None, "NO", None]])
        schema, _ = source_file.documents(doc)
        self.assertEqual([c["name"] for c in schema["tables"][0]["columns"] if c.get("primary_key")], ["o_id"])

    def test_the_whole_output_kept_and_a_cut_one_refused(self):
        sh = Sh()
        catalog.read(sh, engines.get("cockroachdb"), "tpcc", "public")
        self.assertEqual(sh.keep, catalog.KEEP)
        long = mock.Mock(run=lambda cmd, keep: (0, "x" * keep, ""))
        with mock.patch.object(catalog, "KEEP", 10), self.assertRaisesRegex(RuntimeError, "was cut"):
            catalog.runner(long, engines.get("cockroachdb"), "tpcc")("SELECT 1")

    def test_a_refused_size_view_falls_back(self):
        sizes_chain._REFUSED_SIZE.discard(("", "cockroachdb"))
        sh = Sh(refuse="tenant_span_stats")
        doc = catalog.read(sh, engines.get("cockroachdb"), "tpcc", "public")
        self.assertEqual(len(sh.cmds), 4)
        self.assertTrue(doc["sizes"])

    def test_written_to_its_volume_path(self):
        api, path = Api(), "/Volumes/c/s/io/cockroachdb/catalog/tpcc.public.json"
        got = catalog.write(api, Sh(), engines.get("cockroachdb"), "tpcc", "public", path)
        self.assertEqual((got["path"], got["tables"]), (path, 1))
        self.assertEqual(source_file.loads(api.files[path].decode())["schema"], "public")


if __name__ == "__main__":
    unittest.main()
