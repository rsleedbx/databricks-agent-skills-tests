"""skill_paths: this repo's sibling skill packages on sys.path, found from this file's place in the checkout
(skills/lfc-flowthrough/scripts/lfc_flowthrough/), so FlowThrough's apply and rounds import them by name with nothing
else installed. A skill's folder can be pointed elsewhere with LFC_<SKILL> (upper case, - as _), e.g.
LFC_LFC_CHANGE_SOURCE=<a worktree>/skills/lfc-change-source/scripts."""
import os
import sys
from pathlib import Path

# what FlowThrough's apply, rounds and checks import (lfc-fanin and lfc-medallion: lfc_gateway_control.fanin_cdc's)
FLOWTHROUGH = ("lfc-flowthrough", "lfc-rest", "lfc-change-source", "lfc-log-silver", "lfc-routing", "lfc-fanin", "lfc-medallion",
               "lfc-pipeline-watch", "lfc-gateway-control", "lfc-source-contract", "zerobus-debezium-test")


def tests_repo() -> str:
    """The checkout this module is in (its root)."""
    return str(Path(__file__).resolve().parents[4])


def folder(skill: str) -> str:
    """A skill's scripts folder (the one its package is in)."""
    env = "LFC_" + skill.upper().replace("-", "_")
    return os.path.expanduser(os.environ.get(env) or os.path.join(tests_repo(), "skills", skill, "scripts"))


def add(*names: str) -> list:
    """Each skill's scripts folder put first on sys.path (missing folders skipped): the folders added."""
    out = []
    for s in names or FLOWTHROUGH:
        d = folder(s)
        if os.path.isdir(d) and d not in sys.path:
            sys.path.insert(0, d)
            out.append(d)
    return out
