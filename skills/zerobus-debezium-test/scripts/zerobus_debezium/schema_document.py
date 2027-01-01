"""schema_document: each source's schema as the run reads it (through the UC connection, from the model, or from a
synthetic source) and the source columns the drift checks compare with."""

from __future__ import annotations

import os
import sys

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source", "lfc-source-contract"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from lfc_rest import uc  # noqa: E402
from lfc_source_contract import federation  # noqa: E402
from zerobus_debezium import harness_run, host_reads, remote_schema  # noqa: E402
from zerobus_debezium.remote_schema import (
    CONN_TYPE,
    HIDDEN,
    DTYPE,
    FETCH_MANY,
    FETCH_MYSQL,
    ORACLE_FETCH,
)  # noqa: E402

# --- phase 2: the snapshot in a Volume, the schema through a UC connection, the snapshot contract ---------------------
@tracing.traced()
def fetch_schemas(v: harness_run.Vm, evolve: bool = False) -> None:
    """Every source's canonical schema through the connection (schema-<i>.yaml and .tsv), then their union
    (schema.yaml, .tsv); evolve: the tables whose union changed into changed/<table>.yaml, their names changed.txt.
    Through the connection, never a query a source: the catalog's third hop (FETCH_CATALOG: columns and digits of
    fraction; the host took the first two), a query a CATALOG_BATCH of databases (SQL Server, CockroachDB) or a
    database (PostgreSQL, YugabyteDB); the other engines on FETCH one query a database (FETCH_MANY)."""
    many = (v.s.schema_via != "volume" and v.s.engine not in harness_run.SCHEMA_MODEL
            and v.s.engine not in ("oracle", "mysql"))
    got, prec = {}, {}
    if many and v.s.engine in remote_schema.CATALOG_ENGINES:   # the catalog's third hop (the host took all
        # three): every source's columns and digits of fraction, a remote_query a CATALOG_BATCH of databases
        # (PostgreSQL, YugabyteDB: a database, the connection's)
        scope: dict[str, list[str]] = {}
        for db in v.dbs:
            scope.setdefault(db.database, []).append(db.schema)
        pairs = {(d, x) for d, ss in scope.items() for x in ss}
        for d, q in remote_schema.hops(v.s.engine, scope)[2]:
            for (cd, x), (cols, digits) in remote_schema.by_source(v.q(remote_schema.FETCH_CATALOG.format(
                    conn=v.conn, db=d, catalog=q, dtype=DTYPE.get(v.s.engine, "c.data_type")))).items():
                if (cd, x) in pairs:
                    got.setdefault(cd, {})[x] = cols
                    prec.setdefault(cd, {})[x] = digits
        for d, ss in scope.items():
            for x in ss:
                got.setdefault(d, {}).setdefault(x, [])
                prec.setdefault(d, {}).setdefault(x, {})
    elif many:
        groups: dict[str, list[str]] = {}
        for db in v.dbs:
            groups.setdefault(db.database, []).append(db.schema)
        for database, schemas in groups.items():
            listed = ", ".join(f"'{x}'" for x in schemas)
            got[database] = remote_schema.by_schema(v.q(FETCH_MANY.format(
                conn=v.conn, db=database, schemas=listed, hidden=HIDDEN.get(v.s.engine, ""),
                dtype=DTYPE.get(v.s.engine, "c.data_type"))), schemas)
    for db in v.dbs:
        v.use(db.i)
        if v.s.engine in harness_run.SCHEMA_MODEL:
            model_schema(v, db.i)
            continue
        rows = (got[db.database][db.schema] if many else
                host_reads.schema_rows(v, db) if v.s.schema_via == "volume" else
                v.q(ORACLE_FETCH.format(conn=v.conn, pdb=harness_run.PDB, schema=db.schema) if v.s.engine == "oracle" else
                    FETCH_MYSQL.format(conn=v.conn, db=db.database, schema=db.schema)))
        if not rows:
            raise RuntimeError(f"no columns of {db.database} through {v.conn}")
        if v.s.engine in ("mysql", "oracle"):   # a DATETIME's, DATE's, TIMESTAMP's digits of fraction: 0 to 3 come
            # as milliseconds; also the schema's (schema-tsv-to-canonical.py), which the fan-in decodes by
            v.precision[db.i] = remote_schema.precision(v.wh, v.s.engine, v.conn, db.database, db.schema, got=rows)
        elif v.s.engine == "sqlserver" and many:   # the schema's digits of fraction too, as MySQL's and Oracle's
            v.precision[db.i] = prec[db.database][db.schema]
            rows = [(*r[:6], v.precision[db.i].get((r[0], r[2]))) for r in rows]
        v.write(f"schema-{db.i}.tsv", harness_run.tsv(rows))
        via = "read on the host" if v.s.schema_via == "volume" else f"through the UC connection {v.conn}"
        y = v.py("schema-tsv-to-canonical.py", v.file(f"schema-{db.i}.tsv"),
                 f"{harness_run.LABEL[v.s.engine]} {v.version}, {db.database}'s information_schema {via}").stdout
        v.write(f"schema-{db.i}.yaml", y)
    v.use(1)
    changed = v.file("changed")
    if os.path.isdir(changed):
        for f in os.listdir(changed):
            os.remove(os.path.join(changed, f))
    cur = []
    if evolve:
        v.write("schema-before.yaml", v.read("schema.yaml"))
        cur = ["--current", v.file("schema-before.yaml"), "--changed-dir", changed]
    p = v.py("schema-union.py", *[v.file(f"schema-{db.i}.yaml") for db in v.dbs], *cur, check=False)
    if p.returncode:
        raise RuntimeError(p.stderr.strip()[-300:])
    v.write("schema.yaml", p.stdout)
    v.write("changed.txt", p.stderr)
    v.write("schema.tsv", harness_run.tsv_of(v.file("schema.yaml")))
    v.keyed = {x.split("\t")[0] for x in v.read("schema.tsv").splitlines() if x.split("\t")[4] == "1"}


def model_schema(v: harness_run.Vm, i: int) -> None:
    """Source i's schema from the model it was made from (shaped.yaml, ddl.py's), in the engine's names: unquoted
    names fold to lower case on Informix, upper on Db2 (its foreign keys' too); a time's precision 0 (Debezium sends
    Informix's DATETIME HOUR TO SECOND and Db2's TIME as milliseconds)."""
    with open(v.file("shaped.yaml")) as f:
        m = yaml.safe_load(f)
    fold = str.upper if v.s.engine in harness_run.UPPER else str.lower
    for t in m["tables"]:
        t["name"] = fold(t["name"])
        for c in t["columns"]:
            c["name"] = fold(c["name"])
            if c.get("type") == "time":
                c["precision"] = 0
        for fk in t.get("fk_constraints") or []:
            fk.update(parent_table=fold(fk["parent_table"]), columns=[fold(x) for x in fk["columns"]],
                      parent_columns=[fold(x) for x in fk["parent_columns"]])
    v.write(f"schema-{i}.yaml", yaml.safe_dump(m, sort_keys=False))
    v.write(f"schema-{i}.tsv", harness_run.tsv_of(v.file(f"schema-{i}.yaml")))


def brief(v: harness_run.Vm) -> str:
    cols = {}
    for x in v.read("schema.tsv").splitlines():
        t, _, c, ty, k = x.split("\t")
        cols.setdefault(t, []).append(f"{c} {ty}{' key' if k == '1' else ''}")
    if len(v.model_tables) <= 20:
        return "; ".join(f"{t} ({', '.join(c)})" for t, c in cols.items()) + "; "
    return f"{len(cols)} tables, {sum(map(len, cols.values()))} columns, {len(v.keyed)} with a primary key"


def synth_schema(v: harness_run.Vm) -> None:
    """contract's schema of synthetic sources: the model's, as synth_source.setup wrote it (no source to read it
    from), into the volume."""
    v.upload(f"{v.vol}/_schema/schema.yaml", v.read("schema.yaml").encode())
    v.claim("schema-in-volume", True, f"statschema schema.yaml (the model {v.s.model}, synthetic sources) in "
                                      f"{v.vol}/_schema: {brief(v)}")


def vm_schema(v: harness_run.Vm) -> None:
    """contract's schema of the VM's sources: the model in the engine's names, read on the host, or each source's
    through the run's connection (connection_schemas)."""
    s = v.s
    if s.engine in harness_run.SCHEMA_MODEL or s.schema_via == "volume":   # the model in its names, or read on the host
        try:
            fetch_schemas(v)
        except (RuntimeError, OSError) as x:
            v.claim("schema-in-volume", False, str(x)[:300])
            raise harness_run.Stop("schema-in-volume", 1) from None
        what = (f"the model in {harness_run.LABEL[s.engine]}'s names" if s.engine in harness_run.SCHEMA_MODEL else
                f"{harness_run.LABEL[s.engine]}'s information_schema read on the host")
        v.upload(f"{v.vol}/_schema/schema.yaml", v.read("schema.yaml").encode())
        v.claim("schema-in-volume", True, f"statschema schema.yaml ({what}, each source, then schema-union.py) in "
                                          f"{v.vol}/_schema: {brief(v)}")
    else:
        connection_schemas(v)


def connection_schemas(v: harness_run.Vm) -> None:
    """The run's UC connection, then each source's schema through it: schema-from-connection."""
    s, n = v.s, v.n
    # the schema: each source's information_schema through a POSTGRESQL connection (CockroachDB runs --insecure;
    # PostgreSQL's password read from the source's file on the VM, and kept in the connection only)
    v.conn = n.connection
    ctype = CONN_TYPE.get(s.engine, "POSTGRESQL")
    user, pw = (("root", "unused-insecure-node") if s.engine == "cockroachdb" else
                ("root" if s.engine == "mysql" else harness_run.LOGIN[s.engine][0], v.go(f"cat {v.rd}/src.pw").strip()))
    if s.engine == "oracle":   # an ORACLE connection on the PDB, as LogMiner's common user (it reads every source)
        uc.create_connection(v.api, federation.body(v.conn, "oracle", s.vm_ip, s.src_port, user, pw, service=harness_run.PDB))
    else:
        uc.create_connection(v.api, {"name": v.conn, "connection_type": ctype, "options": {
            "host": s.vm_ip, "port": str(s.src_port), "user": user, "password": pw, "trustServerCertificate": "true"}})
    v.link(f"connection {v.conn}", f"{v.api.host}/explore/connections/{v.conn}")
    try:
        fetch_schemas(v)
    except (RuntimeError, OSError) as x:
        v.claim("schema-from-connection", False, str(x)[:300])
        raise harness_run.Stop("schema-from-connection", 1) from None
    v.claim("schema-from-connection", True, f"remote_query on {'an' if ctype == 'ORACLE' else 'a'} {ctype} connection, "
                                            f"one query a database, then "
                                            f"schema-union.py: {brief(v)}")


@tracing.traced(lambda v, step: f"volume-trace-{step}")
def trace(v: harness_run.Vm, step: str) -> None:
    """The volume keeps, beside the snapshot, the canonical schema silver was built from (statschema's model loads
    it), each source's, the evolved tables' and silver's code: _schema/..., _pipeline/<step>/."""
    from statschema.core.schema_io import load_canonical
    ok, what = True, ""
    try:
        t = load_canonical(v.file("schema.yaml"))
        what = f"{len(t)} tables, {sum(len(x.columns) for x in t)} columns, " \
               f"{sum(len(x.fk_constraints or []) for x in t)} foreign keys"
        for db in v.dbs:
            load_canonical(v.file(f"schema-{db.i}.yaml"))
        put = [("_schema/schema.yaml", "schema.yaml"), (f"_schema/history/{step}-schema.yaml", "schema.yaml")]
        if step == "1-at-T":
            put.append(("_schema/schema-at-T.yaml", "schema.yaml"))
        ch = v.file("changed")
        put += [(f"_schema/tables/{f}", os.path.join("changed", f)) for f in sorted(os.listdir(ch))] \
            if os.path.isdir(ch) else []
        put += [(f"_schema/sources/{v.destp[db.i]}/schema.yaml", f"schema-{db.i}.yaml") for db in v.dbs]
        for to, frm in put:
            v.upload(f"{v.vol}/{to}", open(v.file(frm), "rb").read())
        if getattr(v, "fk_mode", None) == "apply":   # the foreign keys silver derives actions by (with_fk_actions):
            # the model's, which the schema read through the connection lacks; a fan-in reads them here (lfc_fanin
            # dbz_sources). Not when the binlog logs them (fk_mode "logged"): a reader would apply them twice
            fks = [{"name": x["name"], "fk_constraints": x["fk_constraints"]} for x in v.model_tables
                   if x.get("fk_constraints")]
            v.upload(f"{v.vol}/_schema/foreign_keys.yaml", yaml.safe_dump({"tables": fks}, sort_keys=False).encode())
        v.api.mkdir(f"{v.vol}/_schema/tables")   # there before a table evolves (a reader lists it)
        for f in harness_run.CODE:
            v.upload(f"{v.vol}/_pipeline/{step}/{os.path.basename(os.path.dirname(f))}/{os.path.basename(f)}",
                     open(f, "rb").read())
        nch = len(os.listdir(ch)) if os.path.isdir(ch) else 0
    except Exception as x:  # noqa: BLE001 -- the claim says what failed
        ok, what, nch = False, str(x)[:200], 0
    v.claim(f"trace-{step}", ok,
            f"in {v.vol}: the canonical schema ({what}, statschema's model), each source's, {nch} evolved table(s), "
            f"and silver's code ({' '.join(os.path.basename(f) for f in harness_run.CODE)}) at step {step}" if ok else
            f"schema or pipeline files not written to the volume: {what}")


def source_columns(v: harness_run.Vm, db) -> dict | None:
    """{table: source db's columns now}, through the run's UC connection (remote_schema), for the drift its schema
    shows (a dropped column the connector still sends as null); None without a connection (--schema-via volume) or
    when it can't be read (observed)."""
    if not getattr(v, "conn", None):
        return None
    try:
        got = remote_schema.columns(v.wh, v.s.engine, v.conn, harness_run.PDB if v.s.engine == "oracle" else db.database,
                                    db.schema, pdb=harness_run.PDB if v.s.engine == "oracle" else "")
        return {t: [c["name"] for c in cs] for t, cs in got.items()}
    except (RuntimeError, OSError) as x:
        v.observe("source-columns", f"source {db.i}'s columns not read through {v.conn}: {str(x)[:200]}")
        return None


def group_columns(v: harness_run.Vm) -> dict | None:
    """SILVER_BY=group: {table: {member: its source's columns now}}, for the drift each member's schema shows (a
    drop is recorded for the member that made it), one query a source database (remote_schema.names: the members
    sharing one, ONE_DATABASE, in one); None without a connection. A database not read is observed, its members left
    to their events."""
    if not getattr(v, "conn", None):
        return None
    by_db: dict = {}
    for db in v.dbs:
        by_db.setdefault(harness_run.PDB if v.s.engine == "oracle" else db.database, []).append(db)
    out: dict = {}
    for d, dbs in by_db.items():
        try:
            got = remote_schema.names(v.wh, v.s.engine, v.conn, d, [db.schema for db in dbs],
                                      pdb=harness_run.PDB if v.s.engine == "oracle" else "")
        except (RuntimeError, OSError) as x:
            v.observe("source-columns", f"{d}'s columns not read through {v.conn}: {str(x)[:200]}")
            continue
        for db in dbs:
            for t, cs in got.get(db.schema, {}).items():
                out.setdefault(t, {})[v.destp[db.i]] = cs
    return out or None
