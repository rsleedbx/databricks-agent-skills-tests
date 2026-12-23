"""names: every name a run creates, on the VM and in the workspace, from one place; and the patterns sweep finds
them by.

    n = names.of("rlee", "postgres", "tpch", 1764400000)
    n.schema               # rlee_pg_tpch_dbz_1764400000
    n.producer(2, shard=1) # rlee-debezium2-1764400000-s1
    names.patterns("rlee")["container"].match("rlee-debezium-1764400000-s3")

Each name ends in (or holds) the run's epoch, so a leftover is told apart from a run still going by its age. The
engine's short name (pg, crdb, ...) is the one the run's objects have always carried.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

SHORT = {"cockroachdb": "crdb", "yugabytedb": "yb", "postgres": "pg", "mysql": "mysql", "sqlserver": "mssql",
         "oracle": "oracle", "db2": "db2", "informix": "informix"}
E = r"[0-9]{10}"   # an epoch in seconds


def prefix_of(user_name: str) -> str:
    """A user's prefix for the run's names: the part before @, without dots and dashes, in lower case."""
    return re.sub(r"[.-]", "", user_name.split("@")[0]).lower()


@dataclass(frozen=True)
class Names:
    prefix: str
    src: str        # the engine's short name
    model: str
    epoch: int

    # --- the VM ---
    @property
    def network(self) -> str:
        return f"{self.prefix}-{self.src}-dbz-{self.epoch}"

    @property
    def source(self) -> str:
        """The source database's container."""
        return f"{self.prefix}-{self.src}-{self.epoch}"

    @property
    def secondary(self) -> str:
        """SQL Server --ag: the availability group's readable secondary (the source container is its primary)."""
        return f"{self.source}-r"

    @property
    def client(self) -> str:
        """Db2's and Informix's client container (their drivers aren't in the database's image)."""
        return f"{self.prefix}-sq-{self.epoch}"

    @property
    def host_dir(self) -> str:
        return f"/tmp/dbz-{self.prefix}-{self.src}-{self.epoch}"

    def producer(self, i: int = 1, shard: int | None = None) -> str:
        """Source i's Debezium Server (Kafka Connect: the one worker, i=1); shard k of DBZ_SHARDS or a placement."""
        base = f"{self.prefix}-debezium{'' if i == 1 else i}-{self.epoch}"
        return base if shard is None else f"{base}-s{shard}"

    def app_web(self, app: str, i: int) -> str:
        return f"{self.prefix}-{app}-web{i}-{self.epoch}"

    def database(self, i: int) -> str:
        return f"{self.model}{i}"

    # --- the workspace ---
    @property
    def schema(self) -> str:
        return f"{self.prefix}_{self.src}_{self.model}_dbz_{self.epoch}"

    def snapshot_schema(self, i: int) -> str:
        return f"{self.schema}_snap{i}"

    def shared_snapshot_schema(self) -> str:
        """--shared-snapshot: every source's snapshot tables, one a table."""
        return f"{self.schema}_snap"

    def snapshot_pipeline(self, i: int) -> str:
        """SNAP=qbc: source i's query-based snapshot pipeline."""
        return f"{self.connection}-snap{i}"

    def silver_schema(self, i: int, shard: int | None = None) -> str:
        """Source i's silver (lfc_log_silver): its tables, their history, schema_drift and the round state; PIPES=K
        with SPLIT=1 (python -m zerobus_debezium.vm): shard k's, the tables of crc32(name) % K == k."""
        return f"{self.schema}_silver{i}" + ("" if shard is None else f"_s{shard}")

    def split_schema(self, k: int) -> str:
        """SPLIT: merge job k's silver schema."""
        return f"{self.schema}_s{k}"

    @property
    def volume(self) -> str:
        return "snapshot"

    @property
    def principal(self) -> str:
        return f"{self.prefix}-zerobus-dbz-{self.epoch}"

    @property
    def connection(self) -> str:
        return f"{self.prefix}-{self.src}-dbz-{self.epoch}"

    def folder(self, user_name: str) -> str:
        return f"/Users/{user_name}/{self.src}_dbz_{self.epoch}"

    def pipeline(self, k: int | None = None) -> str:
        """Silver's pipeline; PIPES=K: pipeline k."""
        base = f"{self.prefix}-{self.src}-{self.model}-dbz-silver-{self.epoch}"
        return base if k is None else f"{base}-p{k}"

    def silver_pipeline(self, i: int, shard: int | None = None) -> str:
        """python -m zerobus_debezium.vm's SILVER=pipeline: source i's (with PIPES=K and SPLIT=1, its shard k's)."""
        return f"{self.pipeline()}-p{i}" + ("" if shard is None else f"-s{shard}")

    def merge_job(self, k: int | None = None, group: str | None = None) -> str:
        """SILVER=merge: the job (PIPES=K: job k; a placement's group g: its own)."""
        return self.pipeline() + "-merge" + (f"-{group}" if group else "") + ("" if k is None else f"-p{k}")

    @property
    def fanout_job(self) -> str:
        return f"{self.prefix}-{self.src}-{self.model}-dbz-fanout-{self.epoch}"


def of(prefix: str, engine: str, model: str, epoch: int) -> Names:
    return Names(prefix, SHORT[engine], model, epoch)


def patterns(prefix: str) -> dict[str, re.Pattern]:
    """kind -> the pattern every such name a run with this prefix makes matches (each with the epoch in it)."""
    p, src = re.escape(prefix), "(" + "|".join(SHORT.values()) + ")"
    rx = {
        "container": rf"{p}-({src}|debezium[0-9]*|sq|[a-z]+-web[0-9]+)-{E}(-s[0-9]+|-r)?",
        "network": rf"{p}-{src}-dbz-{E}",   # (the prefix in each: a shared VM has other users' runs)
        "host_dir": rf"/tmp/dbz-{p}-{src}-{E}",
        "schema": rf"{p}_{src}_[a-z0-9]+_dbz_{E}(_snap[0-9]+|_s[0-9]+|_silver[0-9]+(_s[0-9]+)?)?",
        "principal": rf"{p}-zerobus-dbz-{E}",
        "connection": rf"{p}-{src}-dbz-{E}",
        "folder": rf"/Users/[^/]+/{src}_dbz_{E}",
        "pipeline": rf"{p}-{src}-[a-z0-9]+-dbz-silver-{E}(-p[0-9]+(-s[0-9]+)?)?",
        "job": rf"{p}-{src}-[a-z0-9]+-dbz-(silver-{E}-merge(-[a-z0-9_]+)?(-p[0-9]+)?|fanout-{E})",
    }
    return {k: re.compile(f"^{v}$") for k, v in rx.items()}


def epoch_of(name: str) -> int | None:
    """The run's epoch in a name the patterns match (the last 10 digits standing alone), or None."""
    got = re.findall(r"(?<![0-9])[0-9]{10}(?![0-9])", name)
    return int(got[-1]) if got else None
