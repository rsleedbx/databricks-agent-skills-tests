"""kafka_connect: the producer for SINK=kafka, Kafka Connect standalone (offsets in a file, no broker) with the
producer pointed at Zerobus's Kafka-compatible endpoint, for connectors that run only on Kafka Connect (YugabyteDB's
own) or to compare with Debezium Server. One worker runs every source's connector. The connectors' settings are
Debezium Server's (engines.source_properties, without the debezium.source. prefix and the offset store, which is
the worker's), so both routes capture alike; kafka-connect/Envelope.java gives each record the change log's row as
Debezium Server's Zerobus sink writes it (cdc_log's columns, the event as `value`), so every reader of cdc_log reads
either route unchanged.

    k = KafkaConnect(go, rd, name, network, podman, "cockroachdb", {1: props}, worker, secrets, java_dir)
    k.start()   # jars once per host (~/.cache/dbz-zerobus), the files, the worker; every connector's task RUNNING

The SASL OAUTHBEARER login is Debezium's Zerobus sink jar's callback handler (JAAS clientId, clientSecret,
workspaceUrl, workspaceId, tables): the secret goes into the worker's file on the host from its file there
(producer.put_secrets), never through this process.
"""
from __future__ import annotations

import os
import shlex
import time
from typing import Callable

from lfc_change_source.producer import put_secrets

CONNECT_IMAGE = "docker.io/apache/kafka:3.7.2"
JDK_IMAGE = "docker.io/library/eclipse-temurin:17-jdk"
CRDB_VERSION = "3.7.0.Final"   # Debezium's CockroachDB connector, the version Debezium Server's image has
PLUGINS = {   # each connector's plugin, downloaded once on the host
    "cockroachdb": ("tgz", (f"https://repo1.maven.org/maven2/io/debezium/debezium-connector-cockroachdb/{CRDB_VERSION}/"
                            f"debezium-connector-cockroachdb-{CRDB_VERSION}-plugin.tar.gz")),
    "yugabytedb": ("jar", ("https://github.com/yugabyte/debezium/releases/download/dz.2.5.2.yb.2026.1.2.0.1/"
                           "yugabytedb-source-connector-dz.2.5.2.yb.2026.1.2.0.1-jar-with-dependencies.jar"))}
YB_CONNECTOR = "io.debezium.connector.postgresql.YugabyteDBConnector"
JAVA = ("Envelope.java", "StringifyField.java")   # kafka-connect/'s transforms, one jar
CACHE = "$HOME/.cache/dbz-zerobus"


def connector_properties(source_props: dict, target_regex: str, target: str) -> dict:
    """A connector's file from Debezium Server's debezium.source.* (and debezium.transforms.*): the prefix off, the
    offset store left to the worker, one task, and the Envelope transform last (every topic matching target_regex to
    target, a String.replaceFirst replacement)."""
    p = {"tasks.max": "1"}
    chain = []
    for k, v in source_props.items():
        if k.startswith("debezium.source."):
            k = k[len("debezium.source."):]
            if not k.startswith("offset."):
                p[k] = v
        elif k == "debezium.transforms":
            chain = [x for x in v.split(",") if x]
        elif k.startswith("debezium.transforms."):
            p[k[len("debezium."):]] = v
    p.update({"transforms": ",".join(chain + ["envelope"]), "transforms.envelope.type": "lfc.connect.Envelope",
              "transforms.envelope.target.regex": target_regex, "transforms.envelope.target.replacement": target})
    return p


def worker_properties(endpoint: str, client_id: str, workspace_url: str, tables: list, plugin: str,
                      secret: str = "@ZB_SECRET@") -> dict:
    """The worker's file: SASL OAUTHBEARER to Zerobus's Kafka endpoint (<endpoint host>:9092) for the worker, its
    producer and admin client; JSON without schemas; offsets in /data; the plugin's folder and the transforms'."""
    host = endpoint.split("://", 1)[-1].rstrip("/")
    jaas = ("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
            f'clientId="{client_id}" clientSecret="{secret}" workspaceUrl="{workspace_url}" '
            f'workspaceId="{host.split(".", 1)[0]}" tables="{",".join(tables)}";')
    p = {}
    for pre in ("", "producer.", "admin."):
        p.update({f"{pre}bootstrap.servers": f"{host}:9092", f"{pre}security.protocol": "SASL_SSL",
                  f"{pre}sasl.mechanism": "OAUTHBEARER",
                  f"{pre}sasl.login.callback.handler.class":
                      "io.debezium.server.databricks.zerobus.ZerobusOAuthBearerLoginCallbackHandler",
                  f"{pre}sasl.jaas.config": jaas})
    p.update({"producer.acks": "all", "producer.compression.type": "none", "producer.enable.idempotence": "false",
              "producer.linger.ms": "20",
              "key.converter": "org.apache.kafka.connect.json.JsonConverter",
              "value.converter": "org.apache.kafka.connect.json.JsonConverter",
              "key.converter.schemas.enable": "false", "value.converter.schemas.enable": "false",
              "offset.storage.file.filename": "/data/offsets.dat", "offset.flush.interval.ms": "1000",
              "plugin.path": f"/plugins/{plugin},/plugins/lfc", "topic.creation.enable": "false"})
    return p


def render(props: dict) -> str:
    return "".join(f"{k}={v}\n" for k, v in props.items())


class KafkaConnect:
    """The worker on the host (run: a shell command there, its output back). connectors: {source index: its file's
    properties} (named by their "name"); worker: worker_properties(); secrets: {placeholder: file on the host}, put
    into every file there; java_dir: kafka-connect/ (Envelope.java and StringifyField.java, built on the host)."""

    def __init__(self, run: Callable, home: str, name: str, network: str, podman: str, plugin: str,
                 connectors: dict, worker: dict, secrets: dict, java_dir: str, dbz_image: str, wait_s: int = 900,
                 sleep: Callable = time.sleep):
        self.run, self.home, self.name, self.network, self.P = run, home, name, network, podman
        self.plugin, self.connectors, self.worker, self.secrets = plugin, connectors, worker, secrets
        self.java_dir, self.dbz_image, self.wait_s, self.sleep = java_dir, dbz_image, wait_s, sleep

    def jars(self) -> None:
        """The plugin, the Zerobus sink jar (its login handler, out of Debezium Server's image) and the transforms'
        jar, each once per host; the transforms rebuilt only when their source changed."""
        kind, url = PLUGINS[self.plugin]
        d = f"{CACHE}/plugins/{self.plugin}"
        get = (f"ls {d}/*/*.jar >/dev/null 2>&1 || {{ rm -rf {d} && mkdir -p {d} && curl -sfL '{url}' | tar xz -C {d}; }}"
               if kind == "tgz" else f"[ -s {d}/connector.jar ] || {{ mkdir -p {d} && curl -sfL -o {d}/connector.jar "
                                     f"'{url}'; }}")
        self.run(f"set -e; mkdir -p {CACHE}/plugins/lfc {CACHE}/cp {CACHE}/src {CACHE}/k; {get}; "
                 f"[ -s {CACHE}/cp/zerobus-sink.jar ] || {self.P} run --rm --entrypoint sh {self.dbz_image} -c "
                 f"'cat /debezium/lib/debezium-server-databricks-zerobus-*.jar' > {CACHE}/cp/zerobus-sink.jar")
        changed = False
        for f in JAVA:   # each source only when it changed, so the jar is rebuilt only then
            with open(os.path.join(self.java_dir, f)) as fh:
                out = self.run(f"S={CACHE}/src/{f}; cat > $S.new; cmp -s $S.new $S && rm $S.new || "
                               f"{{ mv $S.new $S; echo changed; }}", fh.read())
            changed |= "changed" in out
        jar = f"{CACHE}/plugins/lfc/lfc-connect.jar"
        if changed or "no" in self.run(f"[ -s {jar} ] && echo yes || echo no"):
            self.run(f"C={CACHE}; {self.P} run --rm -u 0 -v $C:/c:Z {CONNECT_IMAGE} sh -c 'cp /opt/kafka/libs/"
                     "connect-api-*.jar /opt/kafka/libs/connect-json-*.jar /opt/kafka/libs/kafka-clients-*.jar /c/k/' "
                     f"&& {self.P} run --rm -u 0 -v $C:/c:Z {JDK_IMAGE} sh -c 'cd /c && rm -rf build && javac -d build "
                     f"-cp \"/c/k/*\" {' '.join('src/' + f for f in JAVA)} && jar cf plugins/lfc/lfc-connect.jar -C build "
                     ".' >/dev/null")

    def files(self) -> list:
        """The worker's file and each connector's in <home>/cfg, the secrets put in on the host."""
        cfg = f"{self.home}/cfg"
        names = ["worker"] + [f"connector{i}" for i in sorted(self.connectors)]
        texts = [render(self.worker)] + [render(self.connectors[i]) for i in sorted(self.connectors)]
        self.run(f"umask 077; mkdir -p {cfg} {self.home}/data")
        for n, t in zip(names, texts):
            self.run(f"umask 077; cat > {cfg}/{n}.properties", t)
            put_secrets(self.run, f"{cfg}/{n}.properties", self.secrets, self.name)
        return [f"/cfg/{n}.properties" for n in names]

    def start(self) -> None:
        self.jars()
        args = " ".join(self.files())
        q = shlex.quote(self.name)
        self.run(f"{self.P} rm -f --ignore {q} >/dev/null")
        self.run(f"C={CACHE}; {self.P} run -d --name {q} --network {self.network} -v {self.home}/cfg:/cfg:ro,U "
                 f"-v {self.home}/data:/data:U -v $C/plugins:/plugins:ro,Z -v $C/cp:/extra:ro,Z "
                 f"-e CLASSPATH=/extra/zerobus-sink.jar --entrypoint /opt/kafka/bin/connect-standalone.sh "
                 f"{CONNECT_IMAGE} {args} >/dev/null")
        self.wait()

    def status(self, connector: str) -> str:
        """'<connector state> <its task's state>' from the worker's REST API (inside the container), or the error."""
        import json
        out = self.run(f"{self.P} exec {shlex.quote(self.name)} wget -qO- localhost:8083/connectors/{connector}/status "
                       "2>&1 || true")
        try:
            st = json.loads(out)
        except ValueError:
            return f"NONE {out.strip()[:200]}"
        tasks = st.get("tasks") or [{}]
        return f"{st.get('connector', {}).get('state')} {tasks[0].get('state', 'none')}" + (
            f" {tasks[0].get('trace', '')[:400]}" if tasks[0].get("state") == "FAILED" else "")

    def logs(self) -> str:
        """The worker's state and its log's ERROR lines (or its last lines), for a failure's message."""
        q = shlex.quote(self.name)
        return self.run(f"{self.P} inspect -f '{{{{.State.Status}}}}' {q} 2>&1; {self.P} logs {q} 2>&1 | "
                        "grep -E 'ERROR|Exception|Caused by' | head -8 | cut -c1-400; "
                        f"{self.P} logs --tail 3 {q} 2>&1 | cut -c1-300 || true")

    def wait(self) -> None:
        """Every connector and its task RUNNING (a task starts in the background); a FAILED one, or a worker that
        exited, raises at once, with its log's errors."""
        left, t0 = [c["name"] for c in self.connectors.values()], time.time()
        while left:
            for c in list(left):
                st = self.status(c)
                if st.startswith("RUNNING RUNNING"):
                    left.remove(c)
                elif "FAILED" in st:
                    raise RuntimeError(f"Kafka Connect {c}: {st}")
            if left and "running" not in self.run(f"{self.P} inspect -f '{{{{.State.Status}}}}' "
                                                   f"{shlex.quote(self.name)} 2>&1 || true"):
                raise RuntimeError(f"Kafka Connect worker {self.name} isn't running: {self.logs()}")
            if left and time.time() - t0 > self.wait_s:
                raise TimeoutError(f"Kafka Connect: {', '.join(left)} not RUNNING after {self.wait_s} s: "
                                   f"{self.status(left[0])}; {self.logs()}")
            if left:
                self.sleep(10)
