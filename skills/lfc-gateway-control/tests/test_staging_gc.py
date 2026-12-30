"""Offline checks of lfc_gateway_control.staging_gc.plan: a change file is deleted only when the log holds all its
lines and it has settled (fakes for the Files API).

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import types
import unittest
from unittest import mock

import _paths  # noqa: F401
from lfc_gateway_control import staging_gc as gc
from lfc_rest import Rest


class Cleanup(unittest.TestCase):
    def test_deletes_only_files_landed_whole_and_settled(self):
        body = {"/r/cdc/1/0": b"a\n", "/r/cdc/1/1": b"a\nb\nc\n", "/r/cdc/1/2": b"a\nb\n", "/r/cdc/1/3": b"a\n"}
        fake = types.SimpleNamespace(download=lambda p: body[p])
        f = lambda p, ms: {"path": p, "last_modified": ms}  # noqa: E731
        files = [f("/r/cdc/1/0", 0), f("/r/cdc/1/1", 0), f("/r/cdc/1/2", 0), f("/r/cdc/1/3", 999_000)]
        landed = {"/r/cdc/1/0": 1, "/r/cdc/1/1": 2, "/r/cdc/1/3": 1}
        with mock.patch.object(Rest, "of", return_value=fake):
            rows = gc.plan(None, files, landed, grace=120, now=1000)
        got = {p.split("/")[-1]: (d, why) for p, _, _, d, why in rows}
        self.assertEqual(got["0"], (True, "landed whole"))
        self.assertEqual(got["1"], (False, "landed 2 of 3 lines"))   # still growing when landed: keep
        self.assertEqual(got["2"], (False, "not landed"))
        self.assertFalse(got["3"][0])                                   # changed 1 s ago: within the grace


if __name__ == "__main__":
    unittest.main()
