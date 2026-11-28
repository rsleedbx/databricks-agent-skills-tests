#!/usr/bin/env python3
"""kafka_source.py: read a source contract (contract 1, lfc-source-contract) for a Kafka broker: the bootstrap host and
port, the login, the topic and the SASL password file, for connection.py and pipeline.py. The same checks as
lfc-source-contract's source-env.sh (the file is a JSON object, the contract is 1, the fields have their types); a
contract of another engine is read here and refused by the caller.

    from kafka_source import read, ContractError
    c = read("source.json")     # {"engine", "host", "port", "user", "topic", "sasl_mechanism", "password_file", ...}
"""
from __future__ import annotations

import json
import os

ENGINES = ("sqlserver", "postgres", "mysql", "oracle", "mariadb", "db2", "informix", "cockroachdb", "yugabytedb", "kafka")


class ContractError(Exception):
    """The file doesn't hold a contract 1 this reads; str() is the one line to show."""


def read(path: str) -> dict:
    """The contract's fields; password_file made absolute (relative to the contract's own folder)."""
    if not os.access(path, os.R_OK):
        raise ContractError(f"source-env: {path}: can't read it")
    try:
        with open(path) as f:
            c = json.load(f)
    except ValueError:
        raise ContractError(f"source-env: {path}: not a JSON object")
    if not isinstance(c, dict):
        raise ContractError(f"source-env: {path}: not a JSON object")
    if c.get("contract") is None:
        raise ContractError(f"source-env: {path}: missing contract (the version: \"contract\": 1)")
    if c.get("contract") != 1 or isinstance(c.get("contract"), bool):
        raise ContractError(f"source-env: {path} is contract {c.get('contract')}; this reads contract 1 only")
    problems = []
    engine = c.get("engine") or ""
    if not engine:
        problems.append("missing engine")
    elif engine not in ENGINES:
        problems.append(f"engine {engine} is not one of " + ", ".join(ENGINES))
    for k in ("host", "user"):
        if not (isinstance(c.get(k), str) and c.get(k)):
            problems.append(f"missing {k}")
    port = c.get("port")
    if "port" not in c:
        problems.append("missing port")
    elif not (isinstance(port, int) and not isinstance(port, bool) and 1 <= port <= 65535):
        problems.append("port must be a whole number from 1 to 65535")
    if engine == "kafka" and not (isinstance(c.get("topic"), str) and c.get("topic")):
        problems.append("missing topic")
    for k in ("database", "service", "password", "sql_cmd", "connection", "facts", "name", "topic",
              "sasl_mechanism", "password_file"):
        if k in c and c[k] is not None and not isinstance(c[k], str):
            problems.append(f"{k} must be a string")
    if problems:
        raise ContractError(f"source-env: {path}: " + ", ".join(problems))
    pwf = c.get("password_file") or ""
    if pwf and not os.path.isabs(pwf):
        pwf = os.path.join(os.path.dirname(os.path.abspath(path)), pwf)
    return {"engine": engine, "host": c["host"], "port": port, "user": c["user"], "topic": c.get("topic") or "",
            "sasl_mechanism": c.get("sasl_mechanism") or "PLAIN", "password_file": pwf, "name": c.get("name") or ""}
