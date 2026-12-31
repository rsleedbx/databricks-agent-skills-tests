#!/usr/bin/env python3
"""staging_cassette.py record|replay|show: a gateway's staging files recorded once into a volume (a cassette), and
replayed into a run's staging location in order, so FlowThrough reads them as from a gateway with no source database
(lfc_change_source.cassette; docs/design-lfc-n1.md, T5).

  PY=${PYTHON:-$HOME/.venvs/lfc/bin/python3}   # a venv with this repo's lfc-rest and lfc-change-source on its path
  # one round of a gateway: its schema files, newest snapshots, change files and version files
  $PY -I staging_cassette.py record --root /Volumes/c/s/<staging volume>/<gateway id> --to /Volumes/c/s/cassettes/ct1 \\
      --type sqlserver --capture ct --release "<gateway release>" [--gateway <pipeline id>] [--tables id,...] --profile P
  # later: the change files the gateway wrote since, as the next round
  $PY -I staging_cassette.py record --root ... --to /Volumes/c/s/cassettes/ct1 --append --profile P
  $PY -I staging_cassette.py show /Volumes/c/s/cassettes/ct1 --profile P
  # into a run's staging root, every round (or --upto R, --since R), optionally re-keyed to tenants t001..t050
  $PY -I staging_cassette.py replay /Volumes/c/s/cassettes/ct1 --into /Volumes/c/run/staging/gw1 [--upto 1] \\
      [--tenants 50 [--from-tenant t001]] [--expect-release "<release>" | --expect-root <live staging>] --profile P

In a workspace (a notebook, Genie Code) leave --profile out: main([...]) signs in as the workspace's own identity.
Exit 0: done (warnings printed, --strict makes them exit 1); 1: a release warning under --strict, or a file whose
digest isn't the manifest's; 2: usage or the packages missing.
"""
from __future__ import annotations

import argparse
import json
import sys

try:
    from lfc_change_source import cassette
    from lfc_rest import Rest
except ImportError as x:
    sys.exit(f"staging_cassette.py: {x}: run it with a python that has this repo's lfc-rest and lfc-change-source "
             "packages on its path")


def tenant_names(n: int, width: int = 3) -> list:
    """t001 .. tNNN, the names synth runs give their tenants."""
    return [f"t{i:0{max(width, len(str(n)))}d}" for i in range(1, n + 1)]


def main(argv=None, api=None) -> int:
    p = argparse.ArgumentParser(prog="staging_cassette.py", description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("record", help="copy a gateway's staging files into a cassette")
    r.add_argument("--root", required=True, help="the gateway's staging folder (/Volumes/.../<gateway id>)")
    r.add_argument("--to", required=True, help="the cassette folder (in a volume)")
    r.add_argument("--type", default="", help="the source's connection type (sqlserver, postgresql, ...)")
    r.add_argument("--capture", default="", help="ct, cdc, logical, ...")
    r.add_argument("--release", default="", help="the gateway release the cassette is tied to (a label)")
    r.add_argument("--gateway", default="", help="the gateway's pipeline id (its name and channel go in the manifest)")
    r.add_argument("--tables", default="", help="table ids to keep, comma-separated (default: all)")
    r.add_argument("--append", action="store_true", help="add the change files not recorded yet as the next round")
    s = sub.add_parser("show", help="print a cassette's manifest")
    s.add_argument("cassette")
    s.add_argument("--json", action="store_true")
    y = sub.add_parser("replay", help="copy a cassette's files into a staging location, in order")
    y.add_argument("cassette")
    y.add_argument("--into", required=True, help="the staging root a reader takes as the gateway's")
    y.add_argument("--upto", type=int, help="the last round to copy (default: all)")
    y.add_argument("--since", type=int, default=-1, help="the last round already copied (default: none)")
    y.add_argument("--tenants", type=int, help="re-key the recorded tenant's tables to t001..tN")
    y.add_argument("--from-tenant", help="the recorded schema to re-key (needed when the cassette holds several)")
    y.add_argument("--expect-release", help="warn when the cassette was recorded on another release")
    y.add_argument("--expect-root", help="a live gateway's staging folder: warn when its version files differ")
    y.add_argument("--strict", action="store_true", help="a release warning exits 1")
    for x in (r, s, y):
        x.add_argument("--profile", help="the workspace (laptop); none in a workspace")
    a = p.parse_args(argv)
    api = api or Rest.connect(a.profile)
    if a.cmd == "record":
        m = cassette.record(api, a.root, a.to, source_type=a.type, capture=a.capture, release=a.release,
                            gateway=a.gateway, tables=set(a.tables.split(",")) if a.tables else None, append=a.append)
        print(cassette.show(m))
        return 0
    if a.cmd == "show":
        m = json.loads(api.download(f"{a.cassette.rstrip('/')}/{cassette.MANIFEST}"))
        print(json.dumps(m, indent=1) if a.json else cassette.show(m))
        return 0
    try:
        out = cassette.replay(api, a.cassette, a.into, upto=a.upto, since=a.since,
                              tenants=tenant_names(a.tenants) if a.tenants else None, tenant=a.from_tenant,
                              expect_release=a.expect_release, expect_root=a.expect_root)
    except ValueError as e:
        print(f"staging_cassette.py: {e}", file=sys.stderr)
        return 1
    for w in out["warnings"]:
        print(f"WARN {w}", file=sys.stderr)
    print(f"replayed {out['files']} file(s), round(s) {', '.join(map(str, out['rounds'])) or '-'}, into {a.into}")
    return 1 if a.strict and out["warnings"] else 0


if __name__ == "__main__":
    sys.exit(main())
