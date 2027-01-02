"""The byte-identical proof: every example flowthrough config in the repo (skills/*/examples/*.y*ml) and a few built
configs are planned, and each one's Settings and plan, without the fields the landings change added (Settings.landings,
Settings.databases), hash to the value recorded on origin/main (flowthrough_examples_baseline.json). A one-route config
plans as before. A config new in this change has no main baseline: it is in NEW and tested in test_flowthrough_landings.

    python3 -m unittest skills/lfc-log-silver/tests/test_flowthrough_examples.py
    FT_WRITE_BASELINE=1 python3 ... (run on main's tree only: it records the baseline)
"""
import glob
import hashlib
import json
import os
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
from test_flowthrough_gateways import with_gateways  # noqa: E402  (also puts the skills' scripts on sys.path)
from test_flowthrough_plan import cfg  # noqa: E402

from lfc_log_silver import flowthrough_config as fc  # noqa: E402
from lfc_log_silver import flowthrough_plan as fp  # noqa: E402

REPO = os.path.join(HERE, "..", "..", "..")
BASELINE = os.path.join(HERE, "flowthrough_examples_baseline.json")
NEW = {"mixed-landings.yaml", "bronze-own-landing.yaml"}   # examples this change adds: no main baseline (their tests cover them)
ADDED = ("landings", "databases")    # the Settings fields the landings added


def built() -> dict:
    """Configs built in the tests (the same helpers on main): one gateway, named gateways, hot, a mode, Debezium."""
    dbz = {"debezium.host": "h", "debezium.port": "1433", "debezium.user": "u", "debezium.password_key": "k",
           "debezium.zerobus.client_id": "c", "debezium.zerobus.secret_scope": "s"}
    return {"built:base": cfg(),
            "built:named-gateways": with_gateways({"t002": "sec1", "t003": "sec1"}),
            "built:mode-auto_cdc": cfg(mode="auto_cdc"),
            "built:mode-hybrid": cfg(mode="hybrid"),
            "built:debezium": cfg(transport="debezium_zerobus", **{k.replace(".", "__"): v for k, v in dbz.items()})}


def digest(config) -> dict:
    """sha256 of the plan (its Settings and fields, the new ones left out) and of its summary text."""
    try:
        p = fp.plan(config, epoch=1)
    except fc.ConfigError as e:
        return {"refused": str(e)}
    plan = p.as_dict()
    for k in ADDED:
        plan["settings"].pop(k, None)
    body = json.dumps(plan, sort_keys=True, default=str)
    return {"plan": hashlib.sha256(body.encode()).hexdigest(),
            "summary": hashlib.sha256(p.summary().encode()).hexdigest()}


def recorded() -> dict:
    out = {}
    for path in sorted(glob.glob(os.path.join(REPO, "skills", "*", "examples", "*.y*ml"))):
        name = os.path.basename(path)
        if name not in NEW:
            with open(path) as fh:
                out[name] = digest(fh.read())
    for name, config in built().items():
        out[name] = digest(config)
    return out


class Baseline(unittest.TestCase):
    def test_every_example_plans_as_on_main(self):
        got = recorded()
        if os.environ.get("FT_WRITE_BASELINE"):
            with open(BASELINE, "w") as fh:
                json.dump(got, fh, indent=2, sort_keys=True)
                fh.write("\n")
        with open(BASELINE) as fh:
            want = json.load(fh)
        self.assertEqual(sorted(got), sorted(want))
        for name in want:
            self.assertEqual(got[name], want[name], name)

    def test_the_examples_are_found(self):
        names = {os.path.basename(p) for p in glob.glob(os.path.join(REPO, "skills", "*", "examples", "*.y*ml"))}
        self.assertLessEqual({"hot-real-gateways.yaml", "e2e-merge-connection.yaml", "ladder.yaml"}, names)


if __name__ == "__main__":
    unittest.main()
