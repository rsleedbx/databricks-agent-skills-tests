"""synth_sql's SQL, offline: what each statement takes and leaves out (live_synth_sql.py runs it on a warehouse)."""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from lfc_change_source import synth_sql

COLS = [{"name": "id", "type": "long", "primary_key": True}, {"name": "sym", "type": "string", "primary_key": True},
        {"name": "d", "type": "date"}, {"name": "amt", "type": "decimal", "precision": 8, "scale": 2},
        {"name": "ts", "type": "timestamp", "precision": 7}]
SPEC = synth_sql.Spec({"t": COLS, "small": [{"name": "k", "type": "date", "primary_key": True}]}, {"t": 50, "small": 0},
                      ["mssql1.tpce.tpce1", "mssql1.tpce.tpce2"])


class SynthSql(unittest.TestCase):
    def test_the_first_key_is_the_key_the_others_fixed(self):
        self.assertEqual(synth_sql.value_sql(SPEC, "t", COLS[0], "s", "k", "v"), "CAST(k AS BIGINT)")
        self.assertEqual(synth_sql.value_sql(SPEC, "t", COLS[1], "s", "k", "v"), "lpad(CAST(0 AS STRING), 12, '0')")
        self.assertEqual(synth_sql.value_sql(SPEC, "small", SPEC.tables["small"][0], "s", "k", "v"),
                         "date_add(DATE'2000-01-01', CAST(k AS INT))")   # a date key: one date a key

    def test_a_value_hashes_typed_inputs_and_is_sometimes_null(self):
        v = synth_sql.value_sql(SPEC, "t", COLS[3], "0", "id", "0")
        self.assertIn("CAST(0 AS BIGINT), CAST(id AS BIGINT), CAST(0 AS BIGINT)", v)   # INT and BIGINT hash apart
        self.assertTrue(v.startswith("CASE WHEN ") and "THEN NULL ELSE CAST(" in v and v.endswith("AS DECIMAL(8,2)) END"))

    def test_snapshot_files_one_source_into_its_folder(self):
        q = synth_sql.snapshot_sql(SPEC, "t", 1, "/Volumes/c/s/v/t/mssql1.tpce.tpce2")
        self.assertTrue(q.startswith("INSERT OVERWRITE DIRECTORY '/Volumes/c/s/v/t/mssql1.tpce.tpce2' USING PARQUET"))
        self.assertTrue(q.endswith("FROM range(0, 50, 1, 1)"))   # one file for a small table
        from dataclasses import replace
        big = replace(SPEC, rows={"t": 2 * synth_sql.ROWS_A_FILE + 1, "small": 0})
        q = synth_sql.snapshot_sql(big, "t", 0, "/p")
        self.assertTrue(q.endswith(f"range(0, {2 * synth_sql.ROWS_A_FILE + 1}, 1, 3)"))   # a file a ROWS_A_FILE

    def test_a_round_is_one_insert_for_every_table_and_source(self):
        make, ins = synth_sql.round_sql(SPEC, 2, "`c`.`s`.`_synth_events`")
        self.assertIn("CREATE TABLE IF NOT EXISTS `c`.`s`.`_synth_events`", make)
        plan = re.search(r"VALUES (\(NULL|\(\d).*AS p\(d, op, v, o\)", ins).group(0)
        self.assertEqual(plan.count("'create'"), 4)   # 3 new keys and one created again
        self.assertEqual((plan.count("'update'"), plan.count("'delete'")), (3, 2))   # 2 of a new key, 1 of the snapshot's
        self.assertIn("FROM range(2) s", ins)
        self.assertIn("WHERE p.d IS NOT NULL OR t.rows > 0", ins)   # an empty table: no snapshot key to update

    def test_a_heavy_round_sized_by_its_spec(self):
        from dataclasses import replace
        big = replace(SPEC, creates=50, snapshot_updates=5, recent_updates=20)
        def plan(r, spec=big):
            return re.search(r"VALUES \(\d.*AS p\(d, op, v, o\)", synth_sql.round_sql(spec, r, "e")[1]).group(0)
        self.assertEqual(plan(1).count("'update'"), 2 + 5)        # round 1: no round before to update
        self.assertEqual(plan(2).count("'update'"), 2 + 5 + 20)   # the round before's created keys 3..22
        self.assertIn(f"({3 - synth_sql.KEY_SPAN}, 'update', 10, 65)", plan(2))   # key rows + 1000 + 3: round 1's
        self.assertIn("2 * 10000 + p.v AS ver", synth_sql.round_sql(big, 2, "e")[1])   # versions apart a round
        self.assertEqual(plan(2).count("'update'"), plan(3).count("'update'"))
        few = replace(SPEC, creates=5, recent_updates=20)
        self.assertEqual(plan(2, few).count("'update'"), 2 + 1 + 2)   # at most creates - 3 of the round before's
        with self.assertRaises(ValueError):
            synth_sql.round_sql(replace(SPEC, creates=-1), 1, "e")

    def test_a_round_past_the_values_is_ranges_its_keys_apart_a_round(self):   # x500 a tenant's events (a heavy shape)
        from dataclasses import replace
        huge = replace(SPEC, creates=312500, snapshot_updates=34500, recent_updates=43500)
        self.assertEqual(synth_sql.key_span(999), synth_sql.KEY_SPAN)
        self.assertEqual(synth_sql.key_span(312500), 1000000)   # a round's new keys below the next round's
        q = synth_sql.round_sql(huge, 2, "e")[1]
        self.assertNotIn("VALUES (0, 'create'", q)
        self.assertIn("SELECT 0 + id AS d, 'create' AS op, 0 + id * 0 AS v, 0 + id AS o FROM range(312500)", q)
        self.assertIn("SELECT CAST(NULL AS BIGINT) AS d, 'update' AS op, 4 + id * 1 AS v, 312510 + id AS o "
                      "FROM range(34500)", q)
        self.assertIn(f"SELECT {3 - 1000000} + id AS d, 'update' AS op, {5 + 34500} + id * 1 AS v", q)   # round 1's
        self.assertIn("t.rows + 2000000 + p.d", q)
        self.assertIn("2 * 100000 + p.v AS ver", q)   # versions apart a round: 5 + 34500 + 43500 of them
        self.assertLess(len(q), 4000)   # one range a run, not a tuple an event

    def test_tables_with_their_own_counts_are_their_own_inserts_positions_after_each_other(self):
        from dataclasses import replace
        spec = replace(SPEC, changes={"t": (10, 2, 4), "small": (0, 0, 0)})
        ins = synth_sql.round_sql(spec, 2, "e")[1:]
        self.assertEqual(len(ins), 1)   # small: no events, no statement
        self.assertIn("VALUES ('t', 50, 't') AS t(tbl, rows, txn)", ins[0])
        two = replace(SPEC, tables={**SPEC.tables, "u": COLS}, rows={**SPEC.rows, "u": 7},
                      changes={"t": (10, 2, 4), "u": (0, 3, 0)})
        a, b = synth_sql.round_sql(two, 2, "e")[1:3]
        events_t = 2 * (10 + 5 + 2 + 4)   # 2 sources: creates, the specials, snapshot updates, recent
        self.assertIn("(dense_rank() OVER (ORDER BY", a)   # the first group from the round's first position
        self.assertNotIn("+ dense_rank()", a)
        self.assertIn(f"({events_t} + dense_rank() OVER (ORDER BY t.txn, s.id, p.o)) * 4", b)

    def test_a_pad_column_is_its_width_of_hashes(self):
        from dataclasses import replace
        spec = replace(SPEC, tables={"t": COLS + [{"name": synth_sql.PAD, "type": "string"}]}, pads={"t": 300})
        v = synth_sql.value_sql(spec, "t", spec.tables["t"][-1], "0", "k", "0")
        self.assertTrue(v.startswith("substr(concat(sha2(") and v.endswith(", 1, 300)"), v)
        self.assertEqual(v.count("sha2("), 3)   # 128 characters each
        self.assertNotIn("sha2(", synth_sql.value_sql(SPEC, "t", COLS[3], "0", "k", "0"))

    def test_events_as_debeziums_sink_writes_them(self):
        q = synth_sql.log_sql(SPEC, "t", "`c`.`s`.`_synth_events`", 1, "`c`.`s`.cdc_log")
        self.assertTrue(q.startswith("INSERT INTO `c`.`s`.cdc_log (target_table, destination, partition, operation, key, value)"))
        self.assertIn("map('ignoreNullFields', 'false')", q)   # a NULL column is in after, as Debezium sends it
        self.assertIn("datediff(", q)                            # a date as days
        self.assertIn("unix_micros(CAST(", q)                    # DATETIME2(7): nanoseconds
        self.assertIn("CASE WHEN e.operation = 'delete' THEN NULL", q)
        self.assertIn("WHERE e.tbl = 't' AND e.round = 1", q)
        self.assertTrue(q.endswith(") ORDER BY _n"))   # in position order

    def test_a_gateways_schema_file_reads_back_as_its_entry(self):
        from lfc_change_source import gateway_staging
        gw = synth_sql.Spec(SPEC.tables, SPEC.rows, ["tpce.tpce1", "tpce.tpce2"])   # a gateway's: <database>.<schema>
        path, text = synth_sql.gateway_schema(gw, "t", 1)
        e = synth_sql.gateway_entry(gw, "t", 1)
        self.assertEqual(path, f"metadata/table_schemas/{e['id']}/target_schema.0.json")
        got = gateway_staging.parse_schema(text)
        self.assertEqual(list(got), [("tpce", "tpce2", "t")])
        self.assertEqual(got[("tpce", "tpce2", "t")], {k: v for k, v in e.items() if k != "capture"})   # LONG read
        # back as BIGINT, the key columns in order; the file doesn't say how the table is captured (the entry does)
        self.assertEqual(e["capture"], "cdc")
        ct = synth_sql.Spec(SPEC.tables, SPEC.rows, gw.sources, capture={"t": synth_sql.CT})
        self.assertEqual(synth_sql.gateway_entry(ct, "t", 1)["capture"], "ct")
        self.assertEqual(e["keys"], ["id", "sym"])
        self.assertNotEqual(e["id"], synth_sql.gateway_entry(gw, "t", 0)["id"])   # a table id a source
        self.assertEqual(e["columns"], synth_sql.gateway_entry(gw, "t", 0)["columns"])   # its column ids shared

    def test_a_rounds_change_file_a_gateway_and_table(self):
        gw = synth_sql.Spec(SPEC.tables, SPEC.rows, ["tpce.tpce1", "tpce.tpce2"])
        q = synth_sql.gateway_sql(gw, ["t", "small"], "`c`.`s`.`_synth_events`", 3, [1], "/Volumes/c/s/gw2/gw2")
        self.assertTrue(q.startswith("INSERT OVERWRITE DIRECTORY '/Volumes/c/s/gw2/gw2/cdc/r000003-0000' USING TEXT "
                                     "SELECT line FROM ("))   # one file the tables, each line its JSON text
        self.assertTrue(q.endswith(") ORDER BY n, o"))   # every table's lines in position order (o: within one)
        self.assertIn("WHERE e.tbl = 't' AND e.round = 3 AND e.src IN (1) UNION ALL SELECT", q)
        self.assertIn("map('ignoreNullFields', 'false')", q)   # a NULL column is in data
        for col in synth_sql.gateway_entry(gw, "t", 1)["columns"]:
            self.assertIn(f"'{col[2]}', ", q)   # data by column id
        self.assertIn("WHEN 'create' THEN 'INSERT' WHEN 'update' THEN 'UPDATE' ELSE 'DELETE'", q)
        self.assertIn("date_format(", q)                     # a timestamp as text, its microseconds
        self.assertIn("lpad(CAST(e.n AS STRING), 20, '0')", q)   # the cursor: ordered as text

    def test_a_change_tracking_tables_change_file_is_each_keys_net_change_a_round(self):
        gw = synth_sql.Spec(SPEC.tables, SPEC.rows, ["tpce.tpce1", "tpce.tpce2"], capture={"t": synth_sql.CT})
        q = synth_sql.gateway_sql(gw, ["t"], "`c`.`s`.`_synth_events`", 2, [0, 1], "/V/g")
        net = synth_sql.net_sql("`c`.`s`.`_synth_events`", "t", 2)
        self.assertIn(f"FROM ({net}) e WHERE", q)   # its net changes, not every event
        self.assertIn("CASE WHEN max_by(operation, n) = 'delete' THEN 'delete' WHEN min_by(operation, n) = 'create' "
                      "THEN 'create' ELSE 'update' END AS operation, max_by(ver, n) AS ver, max(n) AS n", net)
        self.assertTrue(net.endswith("WHERE tbl = 't' AND round = 2 GROUP BY src, tbl, round, k"))   # a key a round
        cdc = synth_sql.gateway_sql(synth_sql.Spec(SPEC.tables, SPEC.rows, gw.sources), ["t"], "`c`.`s`.`_synth_events`",
                                    2, [0, 1], "/V/g")
        self.assertIn("FROM `c`.`s`.`_synth_events` e WHERE", cdc)   # CDC: every change
        self.assertIn("tbl IN ('a', 'b') AND round <= 3", synth_sql.net_sql("ev", ["a", "b"], upto=3))

    def test_the_expected_state_leaves_out_a_deleted_key(self):
        q = synth_sql.expected_sql(SPEC, "t", "`c`.`s`.`_synth_events`", 2)
        self.assertIn("max_by(operation, n) AS op, max_by(ver, n) AS ver", q)
        self.assertIn("round <= 2", q)
        self.assertTrue(q.endswith("WHERE coalesce(l.op, 'create') <> 'delete'"))


if __name__ == "__main__":
    unittest.main()
