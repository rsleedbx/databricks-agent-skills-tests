"""One landing is the deployment record it was before landings: every example config (skills/lfc-flowthrough/examples,
except the mixed one, which has no main baseline) and the built configs of test_deploy are planned at a fixed epoch, and
deploy.record_of's JSON hashes to the value recorded on origin/main (record_baseline.json). A record with more than one
landing has a "landings" key; that is checked in test_deploy.

    python3 -m unittest skills/lfc-flowthrough/tests/test_record_identity.py
    FT_WRITE_BASELINE=1 python3 ... (run on main's tree only: it records the baseline)
"""
import glob
import hashlib
import json
import os
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys_path = os.path.join(HERE, "..", "scripts")
import sys  # noqa: E402

sys.path.insert(0, sys_path)
from lfc_flowthrough import skill_paths as skills  # noqa: E402

skills.add()
from lfc_flowthrough import deploy as dp  # noqa: E402
from lfc_log_silver import flowthrough_plan as fp  # noqa: E402

from test_deploy import v1  # noqa: E402

EX = os.path.join(HERE, "..", "examples")
BASELINE = os.path.join(HERE, "record_baseline.json")
NEW = {"mixed-landings.yaml", "bronze-own-landing.yaml"}   # this change's examples: no main baseline
EPOCH = 1000


def configs() -> dict:
    out = {}
    for path in sorted(glob.glob(os.path.join(EX, "*.y*ml"))):
        name = os.path.basename(path)
        if name not in NEW:
            with open(path) as fh:
                out[name] = fh.read()
    out["built:gateway"] = v1()
    out["built:hot-view"] = v1(method="view", hot=["a"], flows=1)
    out["built:integrated"] = v1(route="integrated_cdc")
    out["built:debezium"] = v1(route="debezium_zerobus")
    return out


def digest(config) -> str:
    try:
        p = fp.plan(config, epoch=EPOCH)
    except ValueError as e:   # a refused config: its message is the record's identity too
        return "refused: " + str(e)[:200]
    body = json.dumps(dp.record_of(p), sort_keys=True, default=str)
    return hashlib.sha256(body.encode()).hexdigest()


class RecordIdentity(unittest.TestCase):
    def test_one_landing_records_are_the_main_records(self):
        got = {name: digest(c) for name, c in configs().items()}
        if os.environ.get("FT_WRITE_BASELINE"):
            with open(BASELINE, "w") as fh:
                json.dump(got, fh, indent=1, sort_keys=True)
                fh.write("\n")
            self.skipTest("baseline written")
        with open(BASELINE) as fh:
            want = json.load(fh)
        self.assertEqual(sorted(got), sorted(want))
        self.assertEqual({k: v for k, v in got.items() if want[k] != v}, {})


if __name__ == "__main__":
    unittest.main()
