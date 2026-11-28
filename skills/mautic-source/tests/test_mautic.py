"""mautic-source offline: the helpers the scripts share and the pure parts of traffic.py (no container, no network)."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

import mautic_host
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


if __name__ == "__main__":
    unittest.main()
