"""zerobus_debezium.vm.short offline, the check behind every change-arrival claim (changes-<n>), with the change
log's counts faked: an empty log is short, a log with every expected event is not, and a manifest it can't read
never passes (a jq error once made the shell's expect nothing, so an empty log passed).

    python -m pytest skills/zerobus-debezium-test/tests/test_short.py
"""
import json
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

from zerobus_debezium import vm  # noqa: E402
from zerobus_debezium import harness_run  # noqa: E402

MANIFEST = {"expect": {"orders": {"create": 3, "update": 1, "delete": 1}}}
ALL = {("shop1.public.orders", "create"): 3, ("shop1.public.orders", "update"): 1,
       ("shop1.public.orders", "delete"): 1}


class Short(unittest.TestCase):
    def short(self, have, *manifests):
        with tempfile.TemporaryDirectory() as w:
            for i, m in enumerate(manifests, 1):
                with open(os.path.join(w, f"m1before-{i}.json"), "w") as f:
                    f.write(m if isinstance(m, str) else json.dumps(m))
            v = SimpleNamespace(s=SimpleNamespace(nsrc=len(manifests)), file=lambda f: os.path.join(w, f),
                                destp={i: f"shop{i}.public" for i in range(1, len(manifests) + 1)})
            with mock.patch.object(harness_run, "have", return_value=have):
                return vm.short(v, "1before")

    def test_an_empty_log_is_short(self):
        self.assertIn("shop1.public.orders create 0 of 3", self.short({}, MANIFEST))

    def test_every_event_arrived(self):
        self.assertEqual(self.short(ALL, MANIFEST), "")

    def test_nothing_expected_is_short(self):
        self.assertIn("no expected events", self.short(ALL, {"expect": {}}))

    def test_an_unreadable_manifest_never_passes(self):
        with self.assertRaises(ValueError):
            self.short({}, "not json")
        with self.assertRaises(ValueError):   # one of two, though the other's events arrived
            self.short(ALL, MANIFEST, "not json")


if __name__ == "__main__":
    unittest.main()
