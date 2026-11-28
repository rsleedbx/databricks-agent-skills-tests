#!/usr/bin/env python3
"""show_diagram.py <ingestion pipeline id> [--profile P]: print the pipeline's text diagram to stderr right after it is
created, so whoever ran the create sees which components exist, and save text + Mermaid to $DIAGRAM_MD when set. Never
fails the caller. Profile: --profile, else $PROFILE or $DATABRICKS_CONFIG_PROFILE. Flags from env: SRC_CLOUD, SRC_HOST,
SRC_PRIMARY, SRC_SECONDARY, SRC_FIREWALL, SECRET_STORE, SECRET_KIND, CAPTURE (cdc|ct|cdc+ct), SRC_FACTS (a vm_facts.py
JSON file), SRC_VM (the VM as text), SRC_MODEL, SRC_MODEL_TABLES, SRC_MODEL_SCALE (the data model loaded into the
source). Kafka: BROKER, PRODUCER, PRODUCER_HOST, PROBE (what the API can't see). LAYERS (space-separated
NAME=CATALOG.SCHEMA[,...] after the landing layer), REVERSE_ETL (TARGET[:METHOD[:TABLES]]). DIAGRAM=0 skips it.

    from show_diagram import draw; draw("<pipeline id>", profile="P")
"""
from __future__ import annotations

import argparse
import contextlib
import importlib.util
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

# (env var, pipeline-diagram.py flag), in the order the flags are given
ENV_FLAGS = [("SRC_CLOUD", "--source-cloud"), ("SRC_HOST", "--source-host"), ("SRC_PRIMARY", "--primary"),
             ("SRC_SECONDARY", "--secondary"), ("SRC_FIREWALL", "--firewall"), ("SECRET_STORE", "--secret-store"),
             ("SECRET_KIND", "--secret-kind"), ("CAPTURE", "--capture")]
ENV_FLAGS_AFTER_FACTS = [("SRC_VM", "--vm"), ("SRC_MODEL", "--model"), ("SRC_MODEL_TABLES", "--model-tables"),
                         ("SRC_MODEL_SCALE", "--model-scale"), ("BROKER", "--broker"), ("PRODUCER", "--producer"),
                         ("PRODUCER_HOST", "--producer-host"), ("PROBE", "--probe")]


def _diagram_module():
    """pipeline-diagram.py, loaded by path (its name has a dash): main(argv) and diagram(*args)."""
    spec = importlib.util.spec_from_file_location("pipeline_diagram", os.path.join(HERE, "pipeline-diagram.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def flags(pipeline_id: str, profile: str | None, env=os.environ) -> list:
    """The pipeline-diagram.py command line for the pipeline and the env's flags."""
    fl = ["--pipeline", pipeline_id]
    if profile:
        fl += ["--profile", profile]
    for var, flag in ENV_FLAGS:
        if env.get(var):
            fl += [flag, env[var]]
    if env.get("SRC_FACTS") and os.path.isfile(env["SRC_FACTS"]):
        fl += ["--source-facts", env["SRC_FACTS"]]
    for var, flag in ENV_FLAGS_AFTER_FACTS:
        if env.get(var):
            fl += [flag, env[var]]
    for layer in (env.get("LAYERS") or "").split():
        fl += ["--layer", layer]
    if env.get("REVERSE_ETL"):
        fl += ["--reverse-etl", env["REVERSE_ETL"]]
    return fl


def draw(pipeline_id: str, profile: str | None = None, env=os.environ) -> None:
    """The diagram to stderr (and to $DIAGRAM_MD as text + Mermaid); stdout is never written. Never raises."""
    if env.get("DIAGRAM", "1") != "1":
        return
    profile = profile or env.get("PROFILE") or env.get("DATABRICKS_CONFIG_PROFILE") or None
    fl = flags(pipeline_id, profile, env)
    print(f"Components created for pipeline {pipeline_id}:", file=sys.stderr)
    try:
        mod = _diagram_module()
        text = mod.diagram(*fl, "--format", "text")
        sys.stderr.write(text)
    except (Exception, SystemExit):  # noqa: BLE001  the caller's create already happened: say so, go on
        print("(diagram skipped: pipeline-diagram.py failed)", file=sys.stderr)
    if env.get("DIAGRAM_MD"):
        try:
            with contextlib.redirect_stdout(sys.stderr):
                _diagram_module().main(fl + ["-o", env["DIAGRAM_MD"]])
        except (Exception, SystemExit):  # noqa: BLE001
            pass


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("pipeline_id")
    ap.add_argument("--profile", default=None)
    a = ap.parse_args(argv)
    draw(a.pipeline_id, a.profile)
    return 0


if __name__ == "__main__":
    sys.exit(main())
