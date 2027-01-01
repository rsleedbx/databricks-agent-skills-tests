#!/usr/bin/env python3
"""flowthrough_test.py plan|run <flowthrough.yaml> --profile P [--yes] [--out-dir D]: the config's flowthrough_test
section run on the zerobus_debezium.vm harness, a run a warehouse (lfc_flowthrough.harness; the sibling skills it
imports are put on the path from here). plan prints what run would make and makes nothing.

    python3 skills/lfc-flowthrough/scripts/flowthrough_test.py plan flowthrough.yaml --profile P
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lfc_flowthrough import skill_paths  # noqa: E402

skill_paths.add()
from lfc_flowthrough import harness  # noqa: E402


def main(argv):
    return harness.main(argv)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]) or 0)
