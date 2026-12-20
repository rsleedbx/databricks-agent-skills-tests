"""mautic-source offline: the helpers the scripts share and the pure parts of traffic.py (no container, no network)."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

import mautic_host
import model
import traffic


class MauticHelpers(unittest.TestCase):
    def test_admin_password_has_upper_lower_digit(self):
        for _ in range(20):
            p = mautic_host.admin_password()
            self.assertTrue(p.startswith("Aa1-"))
            self.assertFalse(any(c in p for c in "/+="))

    def test_multipart_carries_every_field(self):
        body, ctype = mautic_host.multipart([("mauticform[formId]", "1"), ("mauticform[name]", "Visitor s-1")])
        text = body.decode()
        self.assertIn('name="mauticform[formId]"', text)
        self.assertIn("Visitor s-1", text)
        self.assertTrue(ctype.startswith("multipart/form-data; boundary="))
        self.assertTrue(text.rstrip().endswith("--"))

    def test_open_hashes_takes_the_unread_last_n(self):
        stats = [{"tracking_hash": "a", "is_read": 0}, {"tracking_hash": "b", "is_read": "1"},
                 {"tracking_hash": "c", "is_read": "0"}, {"tracking_hash": "d", "is_read": 0}, {"is_read": 0}]
        self.assertEqual(traffic.open_hashes(stats, 2), ["c", "d"])
        self.assertEqual(traffic.open_hashes(None, 2), [])

    def test_contact_ids_from_the_contacts_object(self):
        self.assertEqual(traffic.contact_ids({"contacts": {"7": {}, "9": {}}}), ["7", "9"])
        self.assertEqual(traffic.contact_ids({"contacts": []}), [])


SCHEMA = {"tables": [
        {"name": "leads", "row_count": 3, "columns": [{"name": "id", "type": "long", "primary_key": True},
                                                      {"name": "email", "type": "string"},
                                                      {"name": "domain", "type": "string", "generated": "virtual"}]},
        {"name": "lead_fields", "row_count": 2, "columns": [{"name": "alias", "type": "string"}]},
        {"name": "form_results_1_x", "row_count": 4, "columns": [{"name": "f", "type": "integer"}]},
        {"name": "webhook_queue", "row_count": 0, "columns": [{"name": "payload", "type": "string"}]}]}


class Model(unittest.TestCase):
    def test_the_sample_reads_text_columns_of_every_table(self):
        sql = model.samples_sql(SCHEMA, "mautic1")
        self.assertEqual(sql.count("SELECT"), 4 + 3)                 # each table's rows; email, alias, payload
        self.assertIn("FROM `mautic1`.`leads` WHERE `email` IS NOT NULL GROUP BY MD5(`email`)", sql)
        self.assertNotIn("domain", sql)
        self.assertIn("SELECT 'webhook_queue', '', '', COUNT(*), COUNT(*), 0 FROM `mautic1`.`webhook_queue`;", sql)

    def test_apply_scales_what_grows_and_puts_whole_values(self):
        import copy
        schema = copy.deepcopy(SCHEMA)
        stats = {"values": "none", "tables": [{"name": "webhook_queue", "row_count": 0, "columns": []},
                                              {"name": "leads", "columns": [
            {"name": "email", "n_distinct": 1.0, "most_common_values": [{"value": None, "frequency": 1}]}]}]}
        long = 'a:1:{s:4:"list";a:3:{i:0;s:2:"Mr";i:1;s:3:"Mrs";i:2;s:4:"Miss";}}'
        rows = (f"leads\temail\t{b'a@x.com'.hex()}\t2\t3\t2\n"
                f"leads\temail\t{long.encode().hex()}\t1\t3\t2\n"
                "webhook_queue\t\t\t5\t5\t0\n"                                # estimated 0, counted 5
                f"webhook_queue\tpayload\t{b'{}'.hex()}\t4\t4\t1\n")
        schema, stats = model.apply(schema, stats, model.parse(rows))
        rpsf = {t["name"]: t.get("row_count_per_sf") for t in schema["tables"]}
        self.assertEqual(rpsf, {"leads": 3, "lead_fields": None, "form_results_1_x": 4, "webhook_queue": 5})
        self.assertEqual(stats["tables"][0]["row_count"], 5)          # stats takes the count too (shape.py reads it first)
        s = stats["tables"][1]["columns"][0]
        self.assertEqual(s["most_common_values"], [{"value": "a@x.com", "frequency": 0.666667},
                                                   {"value": long, "frequency": 0.333333}])
        self.assertEqual((s["n_distinct"], stats["values"]), (2.0, "all"))


if __name__ == "__main__":
    unittest.main()
