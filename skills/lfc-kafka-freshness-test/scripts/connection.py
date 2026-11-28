#!/usr/bin/env python3
"""connection.py <name> [--profile P] (--source-json F | --bootstrap <host:port> --user <user> --password-file F) [--apply]:
A Unity Catalog connection of type KAFKA (SASL PLAIN, the options bootstrap_servers, sasl_mechanism, user, password)
for the Lakeflow Connect Kafka connector. For Event Hubs: --bootstrap <namespace>.servicebus.windows.net:9093
--user '$ConnectionString', and the connection string in the password file. --source-json (default $SOURCE_JSON): a
source contract with engine kafka (lfc-source-contract; lfc-source-eventhubs writes one) gives all three. The password
goes from the file into the request body, never onto a command line. An existing connection of that name is left as
it is. Prints the plan; changes nothing without --apply.

    from connection import main; main(["name", "--source-json", "source.json", "--apply"], api=api)
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lfc-rest", "scripts"))
from lfc_rest import Rest, not_found

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import json

from kafka_source import ContractError, read

UC_CONNECTIONS = "/api/2.1/unity-catalog/connections"


def main(argv=None, api=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("name")
    ap.add_argument("--profile", default=None)
    ap.add_argument("--bootstrap", default="")
    ap.add_argument("--user", default="")
    ap.add_argument("--password-file", dest="password_file", default="")
    ap.add_argument("--source-json", dest="source_json", default=os.environ.get("SOURCE_JSON", ""))
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    boot, user, pwf = a.bootstrap, a.user, a.password_file
    if a.source_json and not boot:
        try:
            c = read(a.source_json)
        except ContractError as e:
            print(str(e), file=sys.stderr)
            return 2
        if c["engine"] != "kafka":
            print(f"{a.source_json}: engine {c['engine']}, not kafka")
            return 2
        boot = f"{c['host']}:{c['port']}"
        user = user or c["user"]
        pwf = pwf or c["password_file"]
    if not (boot and user and pwf):
        print("--source-json, or --bootstrap, --user and --password-file, are required")
        return 2
    if not (os.path.isfile(pwf) and os.path.getsize(pwf) > 0):
        print(f"{pwf} is missing or empty")
        return 2
    api = Rest.of(api) if api is not None else Rest.connect(a.profile or os.environ.get("PROFILE") or None)
    try:
        have = api.get(f"{UC_CONNECTIONS}/{a.name}")
    except Exception as e:
        if not not_found(e):
            raise
        have = None
    if have is not None:
        opts = have.get("options") or {}
        print(f"exists: {a.name} ({have.get('connection_type')}, bootstrap {opts.get('bootstrap_servers', '?')}); "
              "left as it is")
        return 0
    print(f"plan: connection {a.name}, KAFKA, bootstrap {boot}, SASL PLAIN, user {user}, password from {pwf}")
    if not a.apply:
        print("plan only: run again with --apply")
        return 0
    with open(pwf) as f:
        password = f.read().rstrip("\n")
    body = {"name": a.name, "connection_type": "KAFKA", "comment": "Lakeflow Connect Kafka test",
            "options": {"bootstrap_servers": boot, "sasl_mechanism": "PLAIN", "user": user, "password": password}}
    try:
        made = api.post(UC_CONNECTIONS, body)
    except Exception as e:  # noqa: BLE001  the API's own error, shown
        print(f"connection create refused: {str(e).strip().splitlines()[0][:200] if str(e).strip() else ''}")
        return 1
    out = {"name": made.get("name"), "connection_type": made.get("connection_type"),
           "bootstrap": (made.get("options") or {}).get("bootstrap_servers")}
    print(json.dumps(out, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
