#!/usr/bin/env python3
"""pipeline.py --connection <name> (--topic <topic> | --source-json F) --table <catalog.schema.table> [--profile P]
[--name <pipeline name>] [--starting-offset latest|earliest] [--apply]: A serverless, continuous Lakeflow Connect Kafka
pipeline into one table: the key as STRING, the value as VARIANT (value_transformer JSON without json_options). The
connector is Beta, so the pipeline runs on channel PREVIEW. Prints the spec; with --apply creates it (a continuous
pipeline starts on its own) and prints its id. It runs until stopped: stop it with the pipelines API (or the
pipelines CLI). The catalog and schema must exist. After the create, lfc-pipeline-diagram's show_diagram.py draws what
was made (stderr; BROKER, PRODUCER, PROBE, DIAGRAM_MD from env). --source-json (default $SOURCE_JSON): the topic from a
source contract with engine kafka (lfc-source-contract).

    from pipeline import main; main(["--connection", "c", "--topic", "t", "--table", "a.b.c"], api=api)
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lfc-rest", "scripts"))
from lfc_rest import Rest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lfc-change-source", "scripts"))
from lfc_change_source import pipeline as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kafka_source import ContractError, read

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "lfc-pipeline-diagram", "scripts"))
from show_diagram import draw



def spec_for(name: str, conn: str, cat: str, sch: str, tbl: str, topic: str, offset: str) -> dict:
    """The create request: one table from one Kafka topic, through the named connection."""
    return {"name": name, "serverless": True, "continuous": True, "channel": "PREVIEW", "catalog": cat, "schema": sch,
            "ingestion_definition": {"connection_name": conn, "objects": [{"table": {
                "source_table": "N/A", "destination_catalog": cat, "destination_schema": sch, "destination_table": tbl,
                "connector_options": {"kafka_options": {"topics": [topic], "starting_offset": offset,
                                                        "key_transformer": {"format": "STRING"},
                                                        "value_transformer": {"format": "JSON"}}}}}]}}


def main(argv=None, api=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", default=None)
    ap.add_argument("--connection", default="")
    ap.add_argument("--topic", default="")
    ap.add_argument("--table", default="")
    ap.add_argument("--name", default="")
    ap.add_argument("--starting-offset", dest="offset", default="latest")
    ap.add_argument("--source-json", dest="source_json", default=os.environ.get("SOURCE_JSON", ""))
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    topic = a.topic
    if a.source_json and not topic:
        try:
            c = read(a.source_json)
        except ContractError as e:
            print(str(e), file=sys.stderr)
            return 2
        if c["engine"] != "kafka":
            print(f"{a.source_json}: engine {c['engine']}, not kafka")
            return 2
        topic = c["topic"]
    if not (a.connection and topic and a.table):
        print("--connection, --topic and --table are required")
        return 2
    parts = a.table.split(".", 2)
    if len(parts) != 3 or not all(parts):
        print("--table must be catalog.schema.table")
        return 2
    cat, sch, tbl = parts
    spec = spec_for(a.name or f"lfc-kafka-{tbl}", a.connection, cat, sch, tbl, topic, a.offset)
    print(json.dumps(spec, indent=2))
    if not a.apply:
        print("plan only: run again with --apply")
        return 0
    api = Rest.of(api) if api is not None else Rest.connect(a.profile or os.environ.get("PROFILE") or None)
    try:
        pid = pl.create(api, spec)
    except Exception as e:  # noqa: BLE001  the API's own error, shown
        print(f"pipeline create refused: {str(e).strip().splitlines()[0][:200] if str(e).strip() else ''}")
        return 1
    if not pid:
        return 1
    print(f"pipeline {pid}")
    draw(pid, a.profile)
    return 0


if __name__ == "__main__":
    sys.exit(main())
