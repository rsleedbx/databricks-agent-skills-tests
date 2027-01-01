"""producers: a run's change producers started from T: the destination they write to, each source's connector
settings and secrets, the Debezium Servers (or Kafka Connect) started one per source."""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPTS = os.path.join(HERE, "..")
SKILLS = os.path.join(SCRIPTS, "..", "..")
for dep in ("lfc-rest", "lfc-change-source"):
    sys.path.insert(0, os.path.join(SKILLS, dep, "scripts"))   # a checkout: the sibling skills' packages

from lfc_change_source import tracing  # noqa: E402
from lfc_rest import uc  # noqa: E402
from zerobus_debezium import (
    destination,
    engines,
    harness_run,
    kafka_connect,
    layout,
    names,
    run_in_vm,
    settings,
    source,
)  # noqa: E402

# --- destination and producers ---------------------------------------------------------------------------------------
@tracing.traced()
def make_destination(v: harness_run.Vm) -> str:
    """The schema, cdc_log, a service principal (its secret to a 0600 file on the VM, never here after) and grants."""
    s, n = v.s, v.n
    uc.create_schema(v.api, s.catalog, n.schema)
    v.link(f"schema {s.catalog}.{n.schema}", f"{v.api.host}/explore/data/{s.catalog}/{n.schema}")
    if s.sp_client_id:   # someone else's principal: its application ID, and its secret from SP_SECRET_FILE (kept)
        app = s.sp_client_id
        with open(os.path.expanduser(s.sp_secret_file)) as f:
            secret = f.read().strip()
        v.log(f"service principal: the existing {app} (not removed at the end)")
    else:
        sp, secret = destination.new_principal(v.api, n.principal)
        v.sp_id, app = sp["id"], sp["application_id"]
        v.link(f"service principal {n.principal}",
               f"{v.api.host}/settings/workspace/identity-and-access/service-principals/{sp['id']}")
    v.go(f"umask 077; mkdir -p {v.rd} && cat > {v.rd}/zb.secret", secret)   # on stdin: no command line holds it
    del secret
    destination.change_log(v.wh, s.catalog, n.schema, app, by_table=s.log_partition == "table")
    v.link(f"change log (bronze) {s.catalog}.{n.schema}.cdc_log",
           f"{v.api.host}/explore/data/{s.catalog}/{n.schema}/cdc_log")
    return app


def source_props(v: harness_run.Vm, db, part: list | None = None, pk: str = "", include: str | None = None) -> tuple[str, dict]:
    """Source db's connector settings, as Debezium Server's debezium.source.* (and the slim transform): (its
    table.include.list, the properties). Both producers run the same: Debezium Server, or Kafka Connect (SINK=kafka).
    part, pk: DBZ_SHARDS' server's tables (default every table) and its name's suffix; include: the table.include.list
    itself (one_database: every source's schema's tables)."""
    s, e = v.s, v.e
    pre = names.SHORT[s.engine]
    if s.engine == "cockroachdb":
        conn = {"host": "cockroachdb", "port": 26257, "user": "root", "password": "", "database": db.database,
                "server_name": f"crdb{db.i}", "cursor": db.t_hlc, "enriched": s.enriched_properties,
                "diff": s.before}
    elif s.engine == "mysql":   # a server id of its own a source (a binlog client each)
        conn = {**v.r.conn(db), "host": v.r.box.alias, "port": 3306, "user": "root", "password": "@SRC_PW@",
                "server_id": 5400 + db.i + 100 * int(pk[2:] or 0)}   # a placement's server k: its own
    elif s.engine == "oracle":   # LogMiner's common user (its password the source's), the source's schema in the PDB
        user, port = harness_run.LOGIN[s.engine]
        conn = {"host": v.r.box.alias, "port": port, "user": user, "password": "@SRC_PW@", "service": harness_run.PDB,
                "owner": db.schema}
    else:
        user, port = harness_run.LOGIN[s.engine]
        conn = {**v.r.conn(db), "host": v.r.SECONDARY if s.ag else v.r.box.alias, "port": port, "user": user,
                "password": "@SRC_PW@",   # --ag: Debezium on the readable secondary
                **({"sslmode": "require"} if s.engine == "yugabytedb" else {})}   # YugabyteDB runs --secure
    tables = include or e.include(db.schema, v.tables if part is None else part, db.database)   # Informix:
    # database.owner.table
    folder = "/data" if s.sink == "kafka" else "/debezium/data"
    props = e.source_properties(conn, folder, f"{pre}{db.i}-zerobus{pk}", heartbeat_ms=None, tables=tables,
                                topic_prefix=f"{pre}{db.i}")
    if s.sink == "kafka" and e.seq == "lsn" and s.engine == "yugabytedb":   # its own connector: the shim isn't read
        props.pop("debezium.source.driver.options", None)
    props.update({"debezium.source.task.management.timeout.ms": str(s.dbz_start_timeout_ms),
                  "debezium.source.extended.headers.enabled": "false"})
    if s.drop_fields:
        props.update({"debezium.transforms": "slim",
                      "debezium.transforms.slim.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
                      "debezium.transforms.slim.exclude": s.drop_fields})
    return tables, props


def secrets_of(v: harness_run.Vm) -> dict:
    """The placeholders the producers' files hold, each its file on the host."""
    return {"@ZB_SECRET@": f"{v.rd}/zb.secret",
            **({"@SRC_PW@": f"{v.rd}/src.pw"} if v.s.engine != "cockroachdb" else {})}


@tracing.traced()
def start_producers(v: harness_run.Vm, client_id: str) -> None:
    """A Debezium Server per source from its T: CockroachDB's connector a sinkless changefeed from the cursor,
    streaming once its engine polls (that connector logs no "Starting streaming"); PostgreSQL's the source's slot
    (made at T, so it streams from there), its password put in on the VM from the source's file. SINK=kafka: one
    Kafka Connect worker with every source's connector (start_kafka)."""
    s, n, e = v.s, v.n, v.e
    if s.sink == "kafka":
        return start_kafka(v, client_id)
    if s.engine == "informix":
        informix_image(v)
    parts = layout.servers(s, v.tables)   # DBZ_SHARDS' shards or a placement's servers (layout)
    one = s.dbz_shards == 1 and not s.placement
    every = ",".join(e.include(db.schema, v.tables) for db in v.dbs) if s.one_database else None
    for db, k, part in ((db, k, part) for db in (v.dbs[:1] if every else v.dbs) for k, part in parts.items()):
        pk = "" if one else f"-s{k}"   # server k, its tables (one_database: one server, every source)
        name = n.producer(db.i, None if one else k)
        tables, props = source_props(v, db, part, pk, include=every)
        props.update(run_in_vm.zerobus_sink(v.api, client_id, f"{s.catalog}.{n.schema}.cdc_log"))
        text = engines.render(props) + "".join(x + "\n" for x in s.dbz_extra.splitlines() if x.strip())
        d = run_in_vm.host_producer(v.go, v.rd, f"{v.rd}/src{db.i}{pk}.template.properties", text, name,
                                    f"{s.catalog}.{n.schema}.cdc_log", tables.split(","), s.dbz_image, n.network, v.P,
                                    f"{v.rd}/src{db.i}{pk}", e.seq, run_in_vm.READY.get(s.engine), secrets_of(v),
                                    wait_s=s.dbz_start_wait)
        v.producers.append(name)   # before its start: a start that fails leaves a container for cleanup
        try:
            d.start()
        except (RuntimeError, TimeoutError) as x:
            raise harness_run.Stop(f"Debezium start for {db.database}{pk} failed: {x}") from None
    if s.engine == "mysql":   # T: the binlog position now, at or after where each began; nothing written since
        for db in v.dbs:
            try:
                v.r.position(db)
            except source.Failed as x:
                raise harness_run.Stop(str(x)) from None


def start_kafka(v: harness_run.Vm, client_id: str) -> None:
    """SINK=kafka: one Kafka Connect worker (kafka_connect) with every source's connector, Debezium Server's settings
    (source_props, extra lines too), each record the change log's row by the Envelope transform, all into cdc_log."""
    s, n = v.s, v.n
    log = f"{s.catalog}.{n.schema}.cdc_log"
    conns = {}
    for db in v.dbs:
        _, props = source_props(v, db)
        props.update(x.strip().split("=", 1) for x in s.dbz_extra.splitlines() if "=" in x)   # debezium.source.* too
        conns[db.i] = kafka_connect.connector_properties(props, ".*", log)
    worker = kafka_connect.worker_properties(destination.endpoint(v.api), client_id, v.api.host, [log], s.engine)
    k = kafka_connect.KafkaConnect(v.go, f"{v.rd}/connect", n.producer(1), n.network, v.P, s.engine, conns, worker,
                                   secrets_of(v), os.path.join(SCRIPTS, "kafka-connect"), s.dbz_image,
                                   wait_s=s.producer_wait)   # its connectors RUNNING (--producer-wait)
    v.producers.append(n.producer(1))
    v.kafka = k   # --rounds 0 asks it whether each connector streams (modes.producers)
    try:
        k.start()
    except (RuntimeError, TimeoutError, OSError) as x:
        raise harness_run.Stop(f"Kafka Connect start failed: {str(x)[:400]}") from None


def informix_image(v: harness_run.Vm) -> None:
    """Debezium Server with the Informix JDBC driver and change-stream client in lib/ (Maven Central, from the VM),
    built once per host as --dbz-image."""
    m, (jdbc, cs) = "https://repo1.maven.org/maven2/com/ibm/informix", (settings.IFX_JDBC, settings.IFX_CS)
    try:
        v.go(f"{v.P} image exists {v.s.dbz_image} || {{ d=$(mktemp -d) && cd $d && curl -sfLO {m}/jdbc/{jdbc}/"
             f"jdbc-{jdbc}.jar && curl -sfLO {m}/ifx-changestream-client/{cs}/ifx-changestream-client-{cs}.jar && "
             f"printf 'FROM {settings.DBZ_IMAGE}\\nCOPY --chmod=644 *.jar /debezium/lib/\\n' > Containerfile && "
             f"{v.P} build -q -t {v.s.dbz_image} . >/dev/null; r=$?; cd / && rm -rf \"${{d:?}}\"; exit $r; }}")
    except (RuntimeError, OSError) as x:
        raise harness_run.Stop(f"the Debezium image with the Informix jars failed: {str(x)[:200]}") from None


# --- the run ---------------------------------------------------------------------------------------------------------
def free_port(v: harness_run.Vm) -> None:
    """The published port: src_port, or the next free one up to 30063 (the shared firewall group's range)."""
    p = v.s.src_port
    while p <= 30063 and v.go(f"ss -ltnH 'sport = :{p}' | grep -c . || true").strip() not in ("", "0"):
        p += 1
    if p > 30063:
        raise harness_run.Stop(f"no free port from {v.s.src_port} to 30063 on the VM")
    if p != v.s.src_port:
        v.log(f"port {v.s.src_port} is in use (a kept run?): using {p}")
        import dataclasses
        v.s = dataclasses.replace(v.s, src_port=p)
        v.r.s = v.s
