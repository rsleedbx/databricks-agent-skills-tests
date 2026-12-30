"""Puts the skill's and its dependencies' script folders on sys.path for the offline checks (imported first)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SKILLS = os.path.join(HERE, "..", "..")
for _s in ("lfc-gateway-control", "lfc-rest", "lfc-pipeline-watch", "lfc-source-contract"):
    sys.path.insert(0, os.path.join(SKILLS, _s, "scripts"))
