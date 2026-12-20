"""zerobus_debezium.audit offline: each engine's audit table and triggers, the forms the history check relies on.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_audit.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import audit  # noqa: E402

TABLES = [{"name": "orders", "columns": [{"name": "id", "type": "integer", "primary_key": True},
                                         {"name": "paid", "type": "boolean"}, {"name": "total", "type": "decimal"},
                                         {"name": "at", "type": "timestamp"}, {"name": "note", "type": "varchar"}]},
          {"name": "items", "columns": [{"name": "id", "type": "integer"}]}]


class Triggers(unittest.TestCase):
    def test_each_engine_writes_its_audit_table(self):
        for engine, table in audit.TABLE.items():
            owner = {"postgres": "shop1.", "yugabytedb": "shop1.", "sqlserver": "shop1."}.get(engine, "")
            self.assertIn(f"CREATE TABLE {owner}{table}", audit.triggers(engine, TABLES, schema="shop1"), engine)
        for schema in ("dbo", ""):   # SQL Server: dbo, a source's own database's
            self.assertIn("CREATE TABLE dbo.audit", audit.triggers("sqlserver", TABLES, schema=schema))
        one = audit.triggers("sqlserver", TABLES, schema="tpce2")   # one database, a schema a source
        self.assertIn("WHERE t.schema_id = SCHEMA_ID('tpce2')", one)   # sys.tables: indexed, not information_schema
        self.assertNotIn("dbo", one)

    def test_model_engines_get_three_triggers_per_table(self):
        for engine in ("mysql", "db2", "informix"):
            sql = audit.triggers(engine, TABLES)
            self.assertEqual(sql.count("CREATE TRIGGER"), 6, engine)
        self.assertEqual(audit.triggers("db2", TABLES).count("\n@"), 6)          # the client's terminator
        self.assertIn("IF(NEW.`paid`", audit.triggers("mysql", TABLES))          # a boolean as JSON true/false
        self.assertIn("CAST(N.\"TOTAL\" AS VARCHAR(64))", audit.triggers("db2", TABLES))
        self.assertIn("TRIM(CASE WHEN n.note IS NULL", audit.triggers("informix", TABLES))

    def test_replace_remakes_one_tables_triggers(self):
        sql = audit.triggers("mysql", TABLES, only="orders", replace=True)
        self.assertNotIn("CREATE TABLE", sql)
        self.assertEqual((sql.count("DROP TRIGGER IF EXISTS"), sql.count("CREATE TRIGGER")), (3, 3))
        self.assertNotIn("items", sql)

    def test_refusals(self):
        for args, kw in ((("cockroachdb",), {}), (("postgres",), {}), (("mysql",), {}),
                         (("db2", TABLES), {"replace": True})):
            with self.assertRaises(ValueError):
                audit.triggers(*args, **kw)


if __name__ == "__main__":
    unittest.main()
