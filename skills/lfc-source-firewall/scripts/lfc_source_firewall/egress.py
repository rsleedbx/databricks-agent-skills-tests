"""egress: Databricks' published serverless egress ranges (ip-ranges.json), downloaded and read for one cloud and
region. Stdlib only, no Databricks call.

    from lfc_source_firewall import egress
    doc = egress.fetch()                         # the whole file
    egress.ranges(doc, "azure", "centralus")     # outbound IPv4 CIDRs, unique, sorted
"""
from __future__ import annotations

import json
import urllib.request

URL = "https://www.databricks.com/networking/v1/ip-ranges.json"


def fetch(timeout: float = 60) -> dict:
    """The published file. OSError when it can't be downloaded, ValueError when it isn't JSON."""
    with urllib.request.urlopen(URL, timeout=timeout) as r:
        return json.loads(r.read().decode())


def ranges(doc: dict, cloud: str, region: str) -> list[str]:
    """The outbound IPv4 ranges of one cloud and region, unique, sorted ([] when the file has none for it)."""
    return sorted({c for x in doc.get("prefixes") or []
                   if x.get("type") == "outbound" and x.get("platform") == cloud and x.get("region") == region
                   for c in x.get("ipv4Prefixes") or []})
