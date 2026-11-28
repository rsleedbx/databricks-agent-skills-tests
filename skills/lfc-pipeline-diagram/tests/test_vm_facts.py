"""vm_facts.py offline: the az answers come from a fake runner (no Azure); the SSH answer's lines are parsed as the
remote script prints them (J: JuiceFS mounts, L: container limits, E: engine memory, D: data mount and size)."""
import json
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

import vm_facts

REMOTE = "\n".join([
    "J JuiceFS:vol1 /var/lib/juicefs/vol1",
    "L 2000000000 0 0 17179869184",
    "E MSSQL_MEMORY_LIMIT_MB=8192",
    "D /var/lib/juicefs/vol1/data 2048",
])


class VmFacts(unittest.TestCase):
    def test_remote_lines_become_juicefs_and_db(self):
        jfs = vm_facts._juicefs(REMOTE, "Azure Blob")
        self.assertEqual(jfs, [{"name": "vol1", "mount": "/var/lib/juicefs/vol1", "backend": "Azure Blob"}])
        db = vm_facts._db(REMOTE, "sql1", jfs)
        self.assertEqual(db["cpu"], 2)
        self.assertEqual(db["ram_gb"], 16)
        self.assertEqual(db["engine_ram_gb"], 8)
        self.assertEqual(db["data_mb"], 2048)
        self.assertEqual(db["data_on"], "juicefs")

    def test_azure_facts_from_fake_az(self):
        vm = {"hardwareProfile": {"vmSize": "Standard_D2s_v5"}, "location": "eastus",
              "storageProfile": {"osDisk": {"name": "os"}, "dataDisks": [{"name": "d1"}]}}
        skus = [{"name": "Standard_D2s_v5", "capabilities": [{"name": "vCPUs", "value": "2"},
                                                             {"name": "MemoryGB", "value": "8"}]}]
        disk = {"diskSizeGB": 64, "sku": {"name": "Premium_LRS"}, "diskIOPSReadWrite": 120,
                "diskMBpsReadWrite": 25}
        answers = {"vm": vm, "list-skus": skus, "disk": disk}

        def fake_run(argv, timeout=60, env=None, stdin=None):
            key = "list-skus" if "list-skus" in argv else ("vm" if "show" in argv and "vm" in argv else "disk")
            return 0, json.dumps(answers[key]), ""

        with mock.patch.object(vm_facts, "run", side_effect=fake_run):
            out = json.loads(vm_facts.facts(["azure", "rg", "vm1"]))
        self.assertEqual(out["vm"]["cpu"], 2)
        self.assertEqual(out["vm"]["ram_gb"], 8)
        self.assertEqual([d["role"] for d in out["vm"]["disks"]], ["os", "data"])
        self.assertIsNone(out["db"])


if __name__ == "__main__":
    unittest.main()
