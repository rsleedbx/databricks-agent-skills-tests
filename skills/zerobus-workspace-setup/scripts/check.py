#!/usr/bin/env python3
"""check.py [--profile P] [--table <catalog.schema.table>] [--sp <application id>] [--secret-file F]
[--interfaces grpc,kafka,mqtt] [--from "<command prefix>"]: can a producer write to <table> through Zerobus in this
workspace? Read-only. One line per requirement: PASS / FAIL / WARN, and for each FAIL the command that fixes it
(enable.py, grant.py, or the CLI). Exit code 1 if anything FAILs.
  --sp           the service principal the producer authenticates as (its application ID)
  --secret-file  a 0600 file with its OAuth secret: then a table-scoped token is minted, as the producer would
  --interfaces   which Zerobus interfaces the producer uses (default grpc; grpc also covers the SDKs and REST)
  --from         where the producer runs, for the network check: a prefix that runs a command there, for example
                 "ssh azureuser@20.1.2.3" or "limactl shell <instance> --" (default: this machine)

    from check import main; main(["--table", "c.s.t", "--sp", "<application id>"], api=api)
"""
from __future__ import annotations

import argparse
import os
import shlex
import socket
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "cli-setup", "scripts"))
from laptop import run
from zerobus_setup import (
    connect,
    grants,
    managed_storage_url,
    metastore_summary,
    mint_table_token,
    profile_flag,
    script,
    service_principal,
    table,
    value,
)

PORTS = {"grpc": 443, "kafka": 9092, "mqtt": 8883}
DOMAINS = {"aws": "cloud.databricks.com", "azure": "azuredatabricks.net", "gcp": "gcp.databricks.com"}


class Report:
    def __init__(self):
        self.fails = 0

    def row(self, status: str, label: str, detail: str = "", fix: str = "") -> None:
        print(f"{status:<5} {label:<52} {detail}")
        if status == "FAIL":
            self.fails += 1
        if fix:
            print(f"      fix: {fix}")


def network_check(zb: str, port: int, origin: str) -> str:
    """'open' or 'closed': a TCP connect to the endpoint from this machine, or from `origin` (a command prefix: ssh or a
    VM shell, which runs a bash line there with nc, or /dev/tcp where there's no nc)."""
    if not origin:
        try:
            with socket.create_connection((zb, port), timeout=5):
                return "open"
        except OSError:
            return "closed"
    cmd = (f"if command -v nc >/dev/null; then nc -z -w 5 {zb} {port} >/dev/null 2>&1; else timeout 8 bash -c "
           f"'exec 3<>/dev/tcp/{zb}/{port}' 2>/dev/null; fi && echo open || echo closed")
    prefix = shlex.split(origin)
    # ssh joins its arguments into one string for the remote shell, so the line goes quoted; other prefixes pass it as is
    tail = [f'"{cmd}"'] if origin.startswith("ssh ") else [cmd]
    rc, out, _ = run(prefix + ["bash", "-c"] + tail, timeout=30)
    return out.strip() if rc == 0 else ""


def main(argv=None, api=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", default=None)
    ap.add_argument("--table", default="")
    ap.add_argument("--sp", default="")
    ap.add_argument("--secret-file", default="")
    ap.add_argument("--interfaces", default="grpc")
    ap.add_argument("--from", dest="origin", default="")
    a = ap.parse_args(argv)
    if a.sp and not a.table:
        print("--sp needs --table <catalog.schema.table>")
        return 2
    parts = a.table.split(".", 2) if a.table else ["", "", ""]
    cat, sch, _tbl = (parts + ["", "", ""])[:3]
    api = connect(a.profile, api)
    r = Report()
    pf = profile_flag(a.profile)
    print(f"== Zerobus into {a.table or '(no table: previews and network only)'} in {a.profile or 'this workspace'} "
          f"(interfaces: {a.interfaces}{', as ' + a.sp if a.sp else ''})")

    ms = metastore_summary(api)
    if not ms["metastore_id"]:
        r.row("FAIL", "Unity Catalog metastore assigned", "none", "assign the workspace to a metastore (account admin)")
        return 1
    r.row("PASS", "Unity Catalog metastore assigned", f"{ms['cloud']} {ms['region']}")
    zb = f"{ms['workspace_id']}.zerobus.{ms['region']}.{DOMAINS.get(ms['cloud'], '')}"
    r.row("PASS", "Zerobus endpoint", zb)

    ifaces = a.interfaces.split(",")
    want = ["zerobus_ingest_core"]
    if "kafka" in ifaces:
        want.append("zerobus_kafka_endpoint")
    if "mqtt" in ifaces:
        want.append("zerobus_mqtt_endpoint")
    for s in want:
        v = value(api, s)
        if v == "true":
            r.row("PASS", f"preview {s}", "on")
        else:
            r.row("FAIL", f"preview {s}", v or "not found",
                  f"python3 {script('enable.py')} {pf}{s} --apply   (workspace admin)")
    v = value(api, "zerobus_rescue_column_json")
    if v == "true":
        r.row("PASS", "preview zerobus_rescue_column_json", "on")
    else:
        r.row("WARN", "preview zerobus_rescue_column_json",
              f"{v or 'not found'}: no rescue column for JSON records",
              f"python3 {script('enable.py')} {pf}zerobus_rescue_column_json --apply, if records may not match the table")

    if a.table:
        t = table(api, a.table)
        if t is None:
            r.row("FAIL", "table exists", f"{a.table} not found or not visible",
                  "create it first: Zerobus doesn't create tables")
        else:
            ttype, tfmt = t.get("table_type") or "", t.get("data_source_format") or ""
            tloc, towner = t.get("storage_location") or "", t.get("owner") or ""
            if ttype in ("MANAGED", "STREAMING_TABLE") and (tfmt or "DELTA") == "DELTA":
                r.row("PASS", "table is managed Delta", f"{ttype}, owner {towner}")
            else:
                r.row("FAIL", "table is managed Delta", f"{ttype} {tfmt}",
                      "create it as a managed table (no LOCATION), or use another")
            ds = managed_storage_url(api)
            if ds and tloc.startswith(ds):
                v = value(api, "zerobus_default_storage_write")
                if v == "true":
                    r.row("PASS", "Default Storage table: zerobus_default_storage_write", "on")
                else:
                    r.row("FAIL", "Default Storage table: zerobus_default_storage_write", v or "not found",
                          f"python3 {script('enable.py')} {pf}zerobus_default_storage_write --apply")
            else:
                r.row("PASS", "table storage", "the catalog's own managed storage")

    if a.sp:
        rec = service_principal(api, f'applicationId eq "{a.sp}"')
        if rec.get("displayName"):
            r.row("PASS", "service principal in the workspace", rec["displayName"])
        else:
            r.row("FAIL", "service principal in the workspace", f"{a.sp} not found",
                  "add it to the workspace (an admin), or create one")
        for kind, name, priv in [("catalog", cat, "USE_CATALOG"), ("schema", f"{cat}.{sch}", "USE_SCHEMA"),
                                 ("table", a.table, "SELECT"), ("table", a.table, "MODIFY")]:
            have = grants(api, kind, name, a.sp)
            if priv in have or "ALL_PRIVILEGES" in have:
                r.row("PASS", f"{priv} on {kind} {name} (direct)", "")
            else:
                r.row("FAIL", f"{priv} on {kind} {name} (direct)", "no",
                      f"python3 {script('grant.py')} {pf}--table {a.table} --sp {a.sp} --apply")
        if a.secret_file:
            with open(a.secret_file) as f:
                secret = f.read().rstrip("\n")
            host = api.host
            details = [{"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"], "object_type": "CATALOG",
                        "object_full_path": cat},
                       {"type": "unity_catalog_privileges", "privileges": ["USE SCHEMA"], "object_type": "SCHEMA",
                        "object_full_path": f"{cat}.{sch}"},
                       {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"], "object_type": "TABLE",
                        "object_full_path": a.table}]
            try:
                tok = mint_table_token(host, a.sp, secret, ms["workspace_id"], details)
            except Exception as e:  # noqa: BLE001  the answer shows what refused
                tok = {"error": str(e)[:160]}
            if tok.get("access_token"):
                r.row("PASS", f"table-scoped token for {a.sp}", f"minted (expires in {tok.get('expires_in')}s)")
            else:
                err = f"{tok.get('error') or ''}: {tok.get('error_description') or ''}"[:160]
                r.row("FAIL", f"table-scoped token for {a.sp}", err, "check the secret, then the grants above")
        else:
            r.row("WARN", "table-scoped token", "no --secret-file: not minted")
    else:
        r.row("WARN", "service principal", "no --sp: grants and token not checked")

    ports = [PORTS[i] for i in ifaces if i in PORTS]
    origin_txt = f" from {a.origin}" if a.origin else ""
    for port in ports:
        st = network_check(zb, port, a.origin)
        if st == "open":
            r.row("PASS", f"TCP {port} to the endpoint{origin_txt}", "open")
        else:
            r.row("FAIL", f"TCP {port} to the endpoint{origin_txt}", st or "no answer",
                  f"open outbound {port} to {zb} (firewall, proxy, VPN)")

    print()
    if r.fails == 0:
        print("ready: nothing failed")
    else:
        print(f"{r.fails} requirement(s) failed")
    return 1 if r.fails else 0


if __name__ == "__main__":
    sys.exit(main())
