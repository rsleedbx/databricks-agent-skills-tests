#!/usr/bin/env python3
"""enable.py [--profile P] <setting | interface>... [--apply]: turn on Zerobus previews through the Settings API
(workspace admin). Takes setting names, or the interfaces that need them: core (zerobus_ingest_core), kafka
(zerobus_kafka_endpoint), mqtt (zerobus_mqtt_endpoint), default-storage (zerobus_default_storage_write), rescue
(zerobus_rescue_column_json). Prints each setting's value and the plan; changes nothing without --apply. With no
setting, lists every Zerobus setting and its value.

    from enable import main; main(["--profile", "P", "kafka", "--apply"])
"""
from __future__ import annotations

import argparse
import sys

from lfc_rest import Rest
from zerobus_setup import (
    INTERFACES,
    connect,
    profile_flag,
    turn_on,
    value_text,
)


def main(argv=None, api=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", default=None)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("names", nargs="*", help="setting names, or interfaces: " + ", ".join(INTERFACES))
    a = ap.parse_args(argv)
    api = connect(a.profile, api)
    want = [INTERFACES.get(n, n) for n in a.names]
    pf = profile_flag(a.profile)
    if not want:
        for s in Rest.of(api).pages("/api/2.1/settings-metadata", "settings"):
            name, display = s.get("name") or "", s.get("display_name") or ""
            if "zerobus" in f"{name} {display}".lower():
                print(f"{name:<34} {display:<38} {value_text(api, name)}")
        return 0
    for s in want:
        v = value_text(api, s)
        print(f"{s:<34} {v or 'not found'}")
        if v.startswith("true"):
            continue
        if not v:
            print(f"  not a setting on this workspace: check the name with enable.py {pf}".rstrip())
            continue
        if a.apply:
            try:
                turn_on(api, s)
                print(f"  -> {value_text(api, s)}")
            except Exception:  # noqa: BLE001  the API's refusal is the answer
                print("  refused: needs a workspace admin, or the setting isn't writable through the public API")
        else:
            print("  plan: turn on (run again with --apply)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
