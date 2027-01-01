"""Offline check of lfc_gateway_control.gateway_task.manifest: the version manifest an ingestion pipeline publishes, as captured
from one (fixtures/ingestion_pipeline_manifest.json), reproduced from its id and time.

    python3 -m unittest discover -s skills/lfc-gateway-control/tests
"""
import json
import os
import unittest

import _paths  # noqa: F401
from lfc_gateway_control import gateway_task as g

HERE = os.path.dirname(os.path.abspath(__file__))


class Manifest(unittest.TestCase):
    def test_manifest_as_a_real_applier_publishes_it(self):
        with open(os.path.join(HERE, "fixtures", "ingestion_pipeline_manifest.json")) as f:
            real = json.load(f)
        mine = g.manifest(real["publisher_entity"]["id"], real["last_updated_timestamp_ms"])
        self.assertEqual(mine, real)


if __name__ == "__main__":
    unittest.main()
