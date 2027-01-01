#!/usr/bin/env python3
"""stage_check.py build <dir> --iteration K --change-load-s S | check <run>.times | show: each end-to-end stage against
its expected band (lfc_flowthrough.stage_check). The bands live in skills/lfc-flowthrough/stage-expectations.yaml.

    python3 skills/lfc-flowthrough/scripts/stage_check.py check <route>-n<N>.times
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lfc_flowthrough import skill_paths  # noqa: E402

skill_paths.add()
from lfc_flowthrough import stage_check  # noqa: E402


def main(argv):
    return stage_check.main(argv)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]) or 0)
