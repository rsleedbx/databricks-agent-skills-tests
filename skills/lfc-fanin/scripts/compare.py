"""compare.py <warehouse id> <profile> <catalog> <silver schema A> <silver schema B>: every silver table in B against
the same table in A (count and lfc_medallion.checksum's digest of every row over the columns both have; the change log, state and pipeline
views left out), as JSON.

    python3 -I skills/lfc-fanin/scripts/compare.py <warehouse> <profile> main dbz_run_schema fanin_schema
"""
import json
import os
import sys

for _sib in ("lfc-change-source", "lfc-medallion", "lfc-rest"):   # installed, else beside this skill
    sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", _sib, "scripts"))
from lfc_change_source.engine import Warehouse  # noqa: E402
from lfc_medallion import checksum  # noqa: E402
from lfc_rest import Rest, uc  # noqa: E402


def internal(name: str) -> bool:
    return (name.startswith("_") or name.startswith("cdc_log") or name == "schema_drift" or name.endswith("_snapshot")
            or name.endswith("_changes"))


def _q(cat: str, sch: str, t: str) -> str:
    return ".".join(f"`{x}`" for x in (cat, sch, t))


def compare(s, w, cat: str, a: str, b: str) -> dict:
    """s: a Warehouse; w: an lfc_rest.Rest or a WorkspaceClient."""
    out = {}
    for t in sorted(x["name"] for x in uc.tables(Rest.of(w), cat, b) if not internal(x["name"])):
        try:   # the columns both have: a silver from many sources adds _source, this one doesn't
            ca = {c["name"] for c in checksum.describe(s.sql, _q(cat, a, t))}
            common = [c for c in checksum.describe(s.sql, _q(cat, b, t)) if c["name"] in ca]
            ra, rb = (list(checksum.databricks(s.sql, _q(cat, x, t), common)) for x in (a, b))
            out[t] = {"a": ra, "b": rb, "equal": ra == rb}
        except Exception as e:  # noqa: BLE001  recorded per table, and counted as not equal
            out[t] = {"error": str(e)[:200], "equal": False}
    return {"tables": len(out), "equal": sum(v["equal"] for v in out.values()), "by_table": out}


if __name__ == "__main__":
    wh, profile, cat, a, b = sys.argv[1:6]
    w = Rest.connect(profile)
    print(json.dumps(compare(Warehouse(wh, w), w, cat, a, b)))
