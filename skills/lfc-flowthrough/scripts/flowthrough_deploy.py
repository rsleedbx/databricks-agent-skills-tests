#!/usr/bin/env python3
"""flowthrough_deploy.py apply|status|run|hot|stop|remove <flowthrough.yaml> --profile P: a FlowThrough deployment from this
checkout alone (lfc_flowthrough.apply; the sibling skills it imports are put on the path from here).

    python3 skills/lfc-flowthrough/scripts/flowthrough_deploy.py apply flowthrough.yaml --profile P [--yes]
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lfc_flowthrough import skill_paths  # noqa: E402

skill_paths.add()
from lfc_flowthrough import apply as flowthrough_apply  # noqa: E402

if __name__ == "__main__":
    sys.exit(flowthrough_apply.main(sys.argv[1:]) or 0)
