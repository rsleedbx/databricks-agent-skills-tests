#!/usr/bin/env python3
"""sp.py --name <display name> --secret-file <file> [--profile P] [--table <catalog.schema.table>] [--apply]: for
whoever can create service principals, to hand one to a tester who can't: create the service principal (or reuse the
one with that name), create an OAuth secret into <file> (0600; never printed), and, with --table, grant it there
directly (grant.py). Prints the application ID to hand over with the file. Plan only without --apply.
The tester then runs: SP_CLIENT_ID=<application id> SP_SECRET_FILE=<file> (zerobus-debezium-test).

    from sp import main; main(["--name", "n", "--secret-file", "f", "--apply"], api=api)
"""
from __future__ import annotations

import argparse
import os
import stat
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import grant
from zerobus_setup import SERVICE_PRINCIPALS, connect, service_principal


def main(argv=None, api=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", default=None)
    ap.add_argument("--name", default="")
    ap.add_argument("--secret-file", dest="secret_file", default="")
    ap.add_argument("--table", default="")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    if not (a.name and a.secret_file):
        print("--name and --secret-file are required")
        return 2
    api = connect(a.profile, api)
    rec = service_principal(api, f'displayName eq "{a.name}"')
    sid, app = rec.get("id") or "", rec.get("applicationId") or ""
    if sid:
        print(f"service principal {a.name} exists: application ID {app}")
    elif a.apply:
        try:
            made = api.post(SERVICE_PRINCIPALS, {"schemas": ["urn:ietf:params:scim:schemas:core:2.0:ServicePrincipal"],
                                                 "displayName": a.name, "active": True})
        except Exception as e:  # noqa: BLE001  the refusal is shown, with the API's own words
            print("create refused: needs workspace admin")
            print(str(e).strip().splitlines()[0][:200] if str(e).strip() else "", file=sys.stderr)
            return 1
        sid, app = made.get("id") or "", made.get("applicationId") or ""
        if not sid:
            print("create refused: needs workspace admin")
            return 1
        print(f"created service principal {a.name}: application ID {app}")
    else:
        print(f"plan: create service principal {a.name}")

    if os.path.isfile(a.secret_file) and os.path.getsize(a.secret_file) > 0:
        print(f"secret file {a.secret_file} exists: kept (delete it to make a new secret)")
    elif a.apply:
        try:   # the workspace's proxy to the account's secrets API (the SDK's service_principal_secrets_proxy)
            secret = api.post(f"/api/2.0/accounts/servicePrincipals/{sid}/credentials/secrets").get("secret") or ""
        except Exception as e:  # noqa: BLE001  the API's own error, shown
            print(f"secret create failed: {str(e)[:300]}")
            return 1
        if not secret:
            print("secret create failed")
            return 1
        fd = os.open(a.secret_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(secret + "\n")
        os.chmod(a.secret_file, 0o600)
        mode = oct(stat.S_IMODE(os.stat(a.secret_file).st_mode))[2:]
        print(f"secret written to {a.secret_file} ({mode})")
    else:
        print(f"plan: create an OAuth secret into {a.secret_file} (0600)")

    if a.table:
        grant.main(["--table", a.table, "--sp", app or "<application id>"] + (["--apply"] if a.apply else []),
                   api=api)

    host = api.host
    if sid:
        print(f"LINK service principal {a.name}: {host}/settings/workspace/identity-and-access/service-principals/{sid}")
    if a.apply:
        print(f"hand over: SP_CLIENT_ID={app} and the file {a.secret_file}")
    else:
        print("plan only: run again with --apply")
    return 0


if __name__ == "__main__":
    sys.exit(main())
