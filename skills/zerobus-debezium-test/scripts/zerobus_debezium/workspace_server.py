"""workspace_server: Debezium Server run inside the workspace, as a child process of a notebook or job
(notebooks/debezium-server-zerobus.py calls run()). Its Zerobus sink writes every change, as Debezium's envelope, into
the change log; nothing here writes through Spark. It downloads a Java runtime for the machine's CPU and Debezium
Server once into the Volume, keeps the offsets and the schema history on local disk (copied to the Volume when they
change: a Volume can't take Debezium's appends, and its whole-file rewrites through the mount held up the batches),
writes status.json for the caller, and stops Debezium (SIGTERM: it flushes its offsets) on the STOP file, after
idle_timeout_sec with no new rows, after max_runtime_sec, or when the run is cancelled.

    from zerobus_debezium import workspace_server
    summary = workspace_server.run(widgets, spark, dbutils)   # widgets: WIDGETS' names -> values

Statements it sends: CREATE VOLUME only when the Volume isn't there (run_in_ws makes it first), the producer's row
count at its start and its end, and once every 10 s only with idle_timeout_sec (a count of a growing log, on the same
compute as Debezium).
"""
from __future__ import annotations

import json
import os
import platform
import shutil
import signal
import subprocess
import tarfile
import tempfile
import time
import urllib.request
import zipfile

from zerobus_debezium import destination, engines

# the notebook's widgets and their defaults: what a caller sets (lfc_change_source's WorkspaceDebeziumServer, through
# workspace.producer_params), every other one as here
WIDGETS = {"name": "dbz", "engine": "postgres", "catalog": "", "schema": "cdc", "volume": "debezium",
           "log_table": "cdc_log", "db_host": "<db-host>", "db_port": "5432", "db_name": "", "db_user": "<db-user>",
           "secret_scope": "<scope>", "secret_key": "<db-password-key>",
           "zb_client_id": "<service principal application id>", "zb_secret_key": "<oauth-secret-key>",
           "zb_endpoint": "", "tables": "", "db_schema": "", "offsets_on": "local", "conn_options": "",
           "slot_name": "dbz_slot", "publication_name": "dbz_publication", "heartbeat_ms": "10000",
           "debezium_version": "3.7.0.Final", "java_major": "21", "idle_timeout_sec": "", "max_runtime_sec": "3600",
           "start_timeout_sec": "600"}
ARCH = {"x86_64": "x64", "amd64": "x64", "aarch64": "aarch64", "arm64": "aarch64"}   # serverless runs x64 or ARM
# the runtime's own Java options are for its Java 8 (PrintGCDateStamps): Java 21 refuses them
JAVA_OPT_VARS = ("JAVA_OPTS", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS")
AGENT = {"User-Agent": "debezium-notebook/1.0"}   # urllib's default is refused


def _download(url: str, cache: str, fname: str) -> str:
    """url's file in the cache (the Volume), downloaded once; producers started together don't read each other's half
    copy."""
    if not os.path.exists(f"{cache}/{fname}"):
        print(f"downloading {url}")
        tmp = os.path.join(tempfile.gettempdir(), fname)
        with urllib.request.urlopen(urllib.request.Request(url, headers=AGENT)) as r, open(tmp, "wb") as f:
            shutil.copyfileobj(r, f)
        part = f"{cache}/{fname}.{os.getpid()}.part"
        shutil.copy(tmp, part)
        os.replace(part, f"{cache}/{fname}")
    return f"{cache}/{fname}"


def class_java(jar: str) -> int:
    """The Java version a jar's classes need (class-file major version - 44)."""
    with zipfile.ZipFile(jar) as z:
        c = next(n for n in z.namelist() if n.endswith(".class") and "module-info" not in n)
        return int.from_bytes(z.read(c)[6:8], "big") - 44


def install(engine, cache: str, debezium_version: str, java_major: str) -> tuple:
    """Debezium Server and a Java runtime for this CPU, unpacked in a new local folder (the compute can be reused),
    with an engine's driver Debezium Server doesn't ship (Informix): (run folder, DEBEZIUM home, JAVA_HOME)."""
    v, j, arch = debezium_version, java_major, ARCH[platform.machine().lower()]
    os.makedirs(cache, exist_ok=True)
    files = [_download(f"https://repo1.maven.org/maven2/io/debezium/debezium-server-dist/{v}/debezium-server-dist-{v}"
                       ".tar.gz", cache, f"debezium-server-dist-{v}.tar.gz"),
             _download(f"https://api.adoptium.net/v3/binary/latest/{j}/ga/linux/{arch}/jre/hotspot/normal/eclipse",
                       cache, f"temurin-jre-{j}-linux-{arch}.tar.gz")]
    run = tempfile.mkdtemp(prefix="debezium-server-")
    for f in files:
        with tarfile.open(f) as t:
            t.extractall(run)
    subprocess.run(["chmod", "-R", "u+rwX", run], check=True)   # the archives' own modes can leave folders unreadable
    home = os.path.join(run, "debezium-server")
    java = next(os.path.join(run, d) for d in os.listdir(run) if d.startswith("jdk"))
    for coord in engine.jars:   # from Maven Central, cached
        g, art, ver = coord.split(":")
        jar = f"{art}-{ver}.jar"
        shutil.copy(_download(f"https://repo1.maven.org/maven2/{g.replace('.', '/')}/{art}/{ver}/{jar}", cache, jar),
                    f"{home}/lib/{jar}")
    zb = [x for x in os.listdir(f"{home}/lib") if "zerobus" in x]
    if not zb:
        raise RuntimeError(f"Debezium Server {v} has no Zerobus sink in lib/ (it ships from 3.7)")
    print("java:", java, "| zerobus sink:", zb)
    for x in sorted(os.listdir(f"{home}/lib")):
        if x.startswith(("debezium-server-core", f"debezium-connector-{engine.connector.split('.')[3]}")):
            print(f"{x}: needs Java {class_java(f'{home}/lib/{x}')}")
    return run, home, java


class Files:
    """A file kept on local disk and its copy in the Volume: restored from the copy at the start, copied back when it
    changed (one whole-file write) and once Debezium has stopped."""

    def __init__(self, pairs: list):
        self.pairs, self.seen = pairs, {}
        for local, vol in pairs:
            if os.path.exists(vol):
                shutil.copy(vol, local)

    def sync(self) -> None:
        for local, vol in self.pairs:
            if os.path.exists(local):
                st = os.stat(local)
                if (st.st_size, st.st_mtime) != self.seen.get(local):
                    shutil.copy(local, vol)
                    self.seen[local] = (st.st_size, st.st_mtime)


def log_state(log: str) -> str:
    """READY or FAILED, whichever Debezium logged last; "" before either."""
    with open(log, errors="replace") as f:
        text = f.read()
    pos, m = max((text.rfind(x), x) for x in (engines.READY, engines.FAILED))
    return m if pos >= 0 else ""


def errors(log: str, n: int = 5) -> list:
    """Debezium's last ERROR lines, cut to 500 characters."""
    with open(log, errors="replace") as f:
        return [ln[:500] for ln in f.read().splitlines() if " ERROR " in ln][-n:]


def stop_reason(now: float, start: float, streaming: bool, state: str, exited, stop_file: bool, idle_for: float,
                w: dict) -> str:
    """Why the loop stops now, or "": the engine failed or didn't stream in time, Debezium exited, the STOP file,
    idle_timeout_sec with no new rows, or max_runtime_sec."""
    idle, max_run = int(w["idle_timeout_sec"] or 0), int(w["max_runtime_sec"] or 0)
    start_s = int(w["start_timeout_sec"] or 600)
    if not streaming and state == engines.FAILED:
        return "Debezium's engine failed"
    if not streaming and now - start >= start_s:
        return f"Debezium not streaming after {start_s}s"
    if exited is not None:
        return f"Debezium Server exited with {exited}"
    if stop_file:
        return "STOP file"
    if idle and streaming and idle_for >= idle:
        return f"no new rows for {idle}s"
    if max_run and now - start >= max_run:
        return f"max runtime {max_run}s"
    return ""


def workspace_url(spark, sdk_host: str) -> str:
    """The workspace's own URL, as Zerobus's OAuth takes it: the runtime's spark.databricks.workspaceUrl (a classic
    cluster's SDK host is its regional control plane, centralus-c2.azuredatabricks.net, whose tokens Zerobus refuses
    as "UC token is in invalid format"), else the SDK's host (serverless: the workspace's)."""
    try:
        got = spark.conf.get("spark.databricks.workspaceUrl", None)
    except Exception:  # noqa: BLE001 -- a session without it
        got = None
    if got:
        return got.rstrip("/") if "://" in got else f"https://{got.rstrip('/')}"
    return sdk_host.rstrip("/")


def run(widgets: dict, spark, dbutils, workspace=None) -> dict:
    """Debezium Server for one producer, until a stop trigger: {"why", "rows", "failed"}; raises when it failed.
    widgets: WIDGETS' names (others take the defaults); workspace: a WorkspaceClient (default the notebook's)."""
    w = {**WIDGETS, **{k: v for k, v in widgets.items() if v is not None}}
    if not w["catalog"]:
        w["catalog"] = spark.sql("SELECT current_catalog()").first()[0]
    engine = engines.get(w["engine"])
    log_table = destination.q(w["catalog"], w["schema"], w["log_table"])
    vol = f"/Volumes/{w['catalog']}/{w['schema']}/{w['volume']}"
    if not os.path.isdir(vol):   # run_in_ws makes it first: one statement only for a notebook run by hand
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {destination.q(w['catalog'], w['schema'], w['volume'])}")
    folder = f"{vol}/{w['name']}"   # this producer's offsets, schema history, STOP file and status
    os.makedirs(folder, exist_ok=True)
    if workspace is None:
        from databricks.sdk import WorkspaceClient
        workspace = WorkspaceClient()
    host = workspace_url(spark, workspace.config.host)

    class _Api:   # the one call destination.endpoint() makes, on the notebook's client
        def get(self, path):
            return workspace.api_client.do("GET", path)

    w["zb_endpoint"] = w["zb_endpoint"] or destination.endpoint(_Api())

    def status(state: str, **kw) -> None:   # what WorkspaceDebeziumServer waits on
        with open(f"{folder}/status.json", "w") as f:
            json.dump({"state": state, **kw}, f)

    status("starting")
    print(f"Engine:  {w['engine']}\nZerobus: {w['zb_endpoint']}\nTable:   {log_table}\nFolder:  {folder}")
    rundir, home, java = install(engine, f"{vol}/cache", w["debezium_version"], w["java_major"])
    local_offsets = w["offsets_on"] != "volume"
    files = Files([(f"{rundir}/schema-history.dat", f"{folder}/schema-history.dat"),
                   *([(f"{rundir}/offsets.dat", f"{folder}/offsets.dat")] if local_offsets else [])])
    with open("/proc/meminfo") as f:
        mem_gb = int(f.readline().split()[1]) / 1024 / 1024
    print(f"compute: {os.cpu_count()} cores, {mem_gb:.0f} GB, {platform.machine()}; offsets on "
          f"{'local disk (copied to the Volume)' if local_offsets else 'the Volume'}")
    conn = {"host": w["db_host"], "port": w["db_port"], "user": w["db_user"],
            "password": dbutils.secrets.get(w["secret_scope"], w["secret_key"]),
            "slot": w["slot_name"], "publication": w["publication_name"]}
    if w["db_name"]:
        conn["service" if w["engine"] == "oracle" else "database"] = w["db_name"]
    if w["db_schema"]:
        conn["owner"] = w["db_schema"]
    if w["conn_options"]:
        conn.update(json.loads(w["conn_options"]))
    props = {**engine.source_properties(conn, rundir if local_offsets else folder, w["name"], int(w["heartbeat_ms"]),
                                        history_folder=rundir, tables=w["tables"] or None),
             **engines.sink_properties(w["zb_endpoint"], host, w["zb_client_id"],
                                       dbutils.secrets.get(w["secret_scope"], w["zb_secret_key"]),
                                       f"{w['catalog']}.{w['schema']}.{w['log_table']}")}
    port = str(engines.free_port())   # Debezium Server's HTTP, not 8080: a classic driver can have it taken
    props["quarkus.http.port"] = port
    os.makedirs(f"{home}/config", exist_ok=True)
    conf = f"{home}/config/application.properties"   # mode 0600, local disk only: it holds the two secrets
    with os.fdopen(os.open(conf, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(engines.render(props))
    prefix = props["debezium.source.topic.prefix"]
    del props, conn

    def rows() -> int:   # this producer's change rows (its topic prefix); heartbeats don't count
        return spark.sql(f"SELECT count(*) FROM {log_table} WHERE startswith(destination, '{prefix}.')").first()[0]

    stop_file, log = f"{folder}/STOP", os.path.join(rundir, "debezium.log")
    stop = {"asked": False}
    try:
        signal.signal(signal.SIGTERM, lambda *_: stop.update(asked=True))
    except ValueError as x:
        print(f"SIGTERM handler not set: {x}")
    if os.path.exists(stop_file):
        os.remove(stop_file)
    env = {k: v for k, v in os.environ.items() if k not in JAVA_OPT_VARS}
    env.update(JAVA_HOME=java, PATH=f"{java}/bin:{os.environ['PATH']}", QUARKUS_HTTP_PORT=port)
    print(f"Debezium Server's HTTP port: {port}")
    out = open(log, "w")  # noqa: SIM115 -- the child writes to it; closed in finally
    proc, why, streaming = None, "", False
    try:   # from here on, finally stops Debezium and removes the settings file
        start_rows = last_rows = rows()   # before the start: a failing query leaves nothing running
        proc = subprocess.Popen(["bash", "run.sh"], cwd=home, env=env, stdout=out, stderr=subprocess.STDOUT)
        print(f"Debezium Server started, pid {proc.pid}")
        start = last_change = time.time()
        while not stop["asked"]:
            time.sleep(10)
            now = time.time()
            state = "" if streaming else log_state(log)
            if state == engines.READY:
                streaming, last_change = True, now
                status("streaming", since=int(now))
            elif not streaming:
                status("starting", errors=errors(log, 3))
            files.sync()
            if w["idle_timeout_sec"] and streaming:   # the only count in the loop: idle needs one
                n = rows()
                if n != last_rows:
                    last_rows, last_change = n, now
            why = stop_reason(now, start, streaming, state, proc.poll(), os.path.exists(stop_file), now - last_change, w)
            if why:
                if why == "STOP file":
                    os.remove(stop_file)
                break
        else:
            why = "SIGTERM (job cancelled)"
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()   # Debezium flushes its offsets on SIGTERM
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
        out.close()
        os.remove(conf)
    with open(log, errors="replace") as f:
        tail = f.read().splitlines()
    files.sync()
    failed = why.startswith(("Debezium Server exited", "Debezium's engine", "Debezium not streaming"))
    errs = [ln for ln in tail if " ERROR " in ln or "Exception" in ln][-40:]
    n = rows() - start_rows
    status("failed" if failed else "stopped", why=why, rows=n, errors=[e[:500] for e in errs[-5:]])
    print(f"Stopped: {why}. Rows this run: {n}. Offsets saved: {os.path.exists(f'{folder}/offsets.dat')}")
    print("\n".join(errs)[-4000:] or "no ERROR lines")
    if failed:
        print("\n".join(tail[-80:]))
        raise RuntimeError(why)
    return {"why": why, "rows": n, "failed": failed, "prefix": prefix, "log": log_table}
