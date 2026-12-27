"""grant_self_stop: give the app's own service principal CAN_MANAGE on the app, so it can stop itself when idle.

The service principal exists only once the app does, so this runs after the first deploy (a bundle can't name it):

    python3 scripts/grant_self_stop.py --profile <profile> [--app ft-config]

PATCH adds to the app's permissions; users' CAN_USE from the bundle stays.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "skills" / "lfc-rest" / "scripts"))
from lfc_rest import Rest  # noqa: E402


def grant(api: Rest, app: str) -> str:
    """The app's service principal client id, after granting it CAN_MANAGE on the app."""
    sp = api.get(f"/api/2.0/apps/{app}")["service_principal_client_id"]
    api.patch(f"/api/2.0/permissions/apps/{app}",
              {"access_control_list": [{"service_principal_name": sp, "permission_level": "CAN_MANAGE"}]})
    return sp


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--profile", help="Databricks CLI profile (leave out in a workspace notebook)")
    ap.add_argument("--app", default="ft-config")
    a = ap.parse_args(argv)
    sp = grant(Rest.connect(a.profile), a.app)
    print(f"{a.app}: service principal {sp} has CAN_MANAGE on the app (idle stop enabled)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
