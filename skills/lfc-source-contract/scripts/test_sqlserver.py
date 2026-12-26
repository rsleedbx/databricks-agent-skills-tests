"""Offline tests of lfc_source_contract.sqlserver's grant statements: the schema grant a gateway source gets on top of
the utility's per-table grants (SELECT and VIEW CHANGE TRACKING, one line a schema, names checked).

  python3 -m unittest test_sqlserver.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from lfc_source_contract import sqlserver


class SchemaGrants(unittest.TestCase):
    def test_one_grant_a_schema(self):
        sql = sqlserver.schema_grants_sql("lfc_user", ["dbo", "t001"])
        self.assertEqual(sql, "GRANT SELECT, VIEW CHANGE TRACKING ON SCHEMA::[dbo] TO [lfc_user];\n"
                              "GRANT SELECT, VIEW CHANGE TRACKING ON SCHEMA::[t001] TO [lfc_user];\n")

    def test_no_schemas_no_sql(self):
        self.assertEqual(sqlserver.schema_grants_sql("lfc_user", []), "")

    def test_refuses_a_name_that_isnt_plain(self):
        with self.assertRaises(ValueError):
            sqlserver.schema_grants_sql("lfc_user", ["dbo]; DROP TABLE x;--"])
        with self.assertRaises(ValueError):
            sqlserver.schema_grants_sql("lfc user", ["dbo"])


if __name__ == "__main__":
    unittest.main()
