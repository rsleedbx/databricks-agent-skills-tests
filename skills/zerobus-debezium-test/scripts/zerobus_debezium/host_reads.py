"""host_reads: what zerobus_debezium.vm reads from the source on its host (the VM over ssh, or a Lima VM) instead of
through a UC connection: the schema with SCHEMA_VIA=volume (the source's information_schema, mapped as the
connection's query maps it), and PostgreSQL's and YugabyteDB's SNAP=files export (COPY ... CSV, while nothing
writes, as the shell).

    rows = host_reads.schema_rows(v, db)   # [(table, ordinal, column, Databricks type, in_pk, default)]
    host_reads.pg_export(v)                # <work>/snap/<table>/<destination prefix>/<table>.csv
"""
from __future__ import annotations

import base64
import io
import os
import re
import tarfile

# vm's: the type map, the literal default rule and the inner query are one, whichever way the schema is read
from zerobus_debezium import vm as _vm  # a cycle (vm imports this module): only its names are read, at call time

NULL = r"\N"   # COPY's NULL, as export.py writes it: vm.CSV's nullValue reads both the same way


def db_type(data_type: str, precision, scale) -> str:
    """A PostgreSQL-dialect data_type's Databricks type, as FETCH's CASE gives it."""
    if data_type == "numeric":
        return f"DECIMAL({precision},{scale})"
    return _vm.PG_TYPES.get(data_type, "STRING")


def literal(default: str) -> str:
    """A column default kept only when it's a literal (quoted, or a number), its cast cut off; else ''."""
    num, cast = _vm.LITERAL_DEFAULT
    if default and (default.startswith("'") or re.search(num, default)):
        return re.sub(cast, "", default)
    return ""


def schema_rows(v, db) -> list[tuple]:
    """Source db's columns from its information_schema on the host, as FETCH returns them through the connection.
    CockroachDB only so far (the shell's SCHEMA_VIA=volume dumps DDL for it alone; the model engines read the model)."""
    if v.s.engine != "cockroachdb":
        raise RuntimeError(f"SCHEMA_VIA=volume: {v.s.engine}'s schema from the host isn't read so far")
    q = _vm.FETCH_INNER.format(dtype="c.data_type", schema=db.schema, hidden=_vm.HIDDEN.get(v.s.engine, ""))
    text = v.src(q.replace("\n", " ") + " ORDER BY 1, 2;", srcq=True)
    rows = []
    for x in text.splitlines()[1:]:
        if not x.strip():
            continue
        t, k, c, dt, p, sc, pk, d = (_vm.unq(f) for f in (x.split("\t") + [""] * 8)[:8])
        d = "" if d == "NULL" else d
        rows.append((t, int(k), c, db_type(dt, p, sc), int(pk), literal(d)))
    return rows


def pg_export(v) -> None:
    """PostgreSQL's and YugabyteDB's SNAP=files: every table of every source by COPY ... CSV (a header, NULL as \\N,
    every other value quoted: Spark reads an unquoted empty field as NULL) in one session, inside the container, then
    one copy off the host into <work>/snap/<table>/<destination prefix>/. It runs before the producers start and
    before round 1: nothing writes between the slot (T) and the copy; YugabyteDB's reads as of T too (yb_read_time,
    the slot's hybrid time), as the shell's."""
    for db in v.dbs:
        v.use(db.i)
        d = f"/tmp/snap/{db.i}"
        at = f"SET yb_read_time TO {db.t_us};\n" if v.s.engine == "yugabytedb" else ""
        stmts = at + "".join(f"\\o {d}/{t}.csv\nCOPY (SELECT * FROM {db.schema}.\"{t}\") TO STDOUT WITH "
                             f"(FORMAT csv, HEADER, NULL '{NULL}', FORCE_QUOTE *);\n" for t in v.tables)
        v.go(f"{v.P} exec {v.n.source} sh -c 'rm -rf {d} && mkdir -p {d}'")
        v.r.sql(stmts, db.database, db.schema)
    raw = v.go(f"{v.P} exec {v.n.source} tar -C /tmp/snap -cf - . | base64 -w0")
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(raw))) as tf:
        for m in tf.getmembers():
            p = m.name.lstrip("./").split("/")
            if not m.isfile() or len(p) != 2 or not p[1].endswith(".csv"):
                continue
            i, t = int(p[0]), p[1][:-4]
            out = os.path.join(v.file("snap"), t, v.destp[i])
            os.makedirs(out, exist_ok=True)
            with open(os.path.join(out, p[1]), "wb") as f:
                f.write(tf.extractfile(m).read())
