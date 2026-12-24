"""synth_source: synthetic sources driven on a warehouse (synth_sql's SQL run), for any test harness: the tables a
shape file makes of a statschema model, every source's snapshot files (written once into a master, a run cut short
keeping what it wrote), each round's change events into an events table and from it the producer's output, the
events so far by operation (a round's manifest), and the expected state, the other side of a digest check. It knows
no harness: statements run through `run`, queries through `rows` (each a callable on SQL text).

    from lfc_change_source import synth_source as ss
    src = ss.SynthSource(spec, "`c`.`s`._synth_events", run=wh.sql, rows=lambda q: wh.sql(q).collect())
    src.write_snapshots("/Volumes/c/s/v", src.snapshot_jobs())   # every table-source folder, 16 at once
    src.round(1, ss.ZerobusLog("`c`.`s`.cdc_log"))                # round 1's events, into the change log
    gw = ss.GatewayStaging({"gw1": ("/Volumes/c/s/gw1/gw1", [0, 1])}, put=api.upload)   # or a gateway's staging
    gw.setup(src); src.round(1, gw)                               # its schema files, then round 1's change files
    so_far = src.so_far(1)                                        # {source index: {table: {operation: count}}}
"""
from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from . import synth_sql

AT_ONCE = 16   # statements at once (a snapshot file a table a source; a round's log insert a table)
BATCH = 512    # table-source folders a master records at once
CANONICAL = {"varchar": "string", "text": "string", "bigint": "long", "int": "integer", "smallint": "short"}
SHAPE = ("table", "like", "rows", "row_bytes", "pad", "creates", "snapshot_updates", "recent_updates")
MASTER_VOLUME, MASTER_DONE = "synth", "synth_done"


def canonical(model_tables: list) -> list:
    """A statschema model's tables as the canonical schema a source's catalog gives (schema.yaml): its columns' names,
    keys and types (varchar as string), the model's generation rules left out."""
    out = []
    for t in model_tables:
        cols = []
        for c in t["columns"]:
            x = {"name": c["name"], "type": CANONICAL.get(c["type"], c["type"])}
            x.update({k: c[k] for k in ("precision", "scale", "primary_key") if c.get(k) is not None})
            cols.append(x)
        out.append({"name": t["name"], "columns": cols})
    return out


def read_shape(path: str) -> dict:
    """A shape file (TSV, a header line, SHAPE's columns): {table: {like, rows, row_bytes, pad, creates,
    snapshot_updates, recent_updates}}: each table a model table's columns (like), its rows a source, a filler column
    of pad characters (synth_sql.PAD), and its events a round (synth_sql.Spec.changes)."""
    with open(os.path.expanduser(path)) as f:
        lines = [x.split("\t") for x in f.read().splitlines() if x.strip()]
    if not lines or tuple(lines[0]) != SHAPE:
        raise ValueError(f"{path}: a shape's header is {' '.join(SHAPE)}")
    return {x[0]: {"like": x[1], **{k: int(x[i]) for i, k in enumerate(SHAPE) if i >= 2}} for x in lines[1:]}


def shaped(model_tables: list, shape: dict) -> list:
    """The shape's tables as model tables: each a copy of its like's (its columns, a PAD column when it has one),
    named as the shape names it, its rows a fixed count."""
    by = {t["name"]: t for t in model_tables}
    missing = sorted({x["like"] for x in shape.values()} - set(by))
    if missing:
        raise ValueError(f"shape: tables the model doesn't have: {', '.join(missing)}")
    return [{**by[x["like"]], "name": t, "row_count": x["rows"], "row_count_per_sf": None,
             "columns": list(by[x["like"]]["columns"]) + ([{"name": synth_sql.PAD, "type": "varchar"}] if x["pad"]
                                                          else [])}
            for t, x in shape.items()]


def rows_at(model_tables: list, sf: float) -> dict:
    """Each table's rows a source has at scale sf, by the model's own rule (statschema shape.py's rows_of): a scaling
    table's row_count_per_sf x sf (at least 1), a fixed one's row_count."""
    return {t["name"]: max(1, round(t["row_count_per_sf"] * sf)) if t.get("row_count_per_sf")
            else int(t.get("row_count") or 0) for t in model_tables}


def spec_of(tables: list, rows: dict, sources: list, shape: dict, seed: int = 0, creates: int = 3,
            snapshot_updates: int = 1, recent_updates: int = 0) -> synth_sql.Spec:
    """The sources' synth_sql.Spec: canonical tables, each source's rows, the sources' destination prefixes; a
    shape's tables their own counts a round and pads, the others the counts given."""
    return synth_sql.Spec({t["name"]: t["columns"] for t in tables}, rows, list(sources), seed=seed,
                          creates=creates, snapshot_updates=snapshot_updates, recent_updates=recent_updates,
                          changes={t: (x["creates"], x["snapshot_updates"], x["recent_updates"])
                                   for t, x in shape.items()},
                          pads={t: x["pad"] for t, x in shape.items() if x["pad"]})


def master_key(spec, model: str, sf) -> str:
    """The master's folder for a spec: <model>-sf<sf>-<hash of every table's generating SQL> (seed, rows, columns,
    synth_sql's value rules: any change, another folder; the source's index and path aren't in it)."""
    sql = "\n".join(synth_sql.snapshot_sql(spec, t, 0, "-") for t in sorted(spec.tables) if spec.rows.get(t))
    return f"{model}-sf{sf}-{hashlib.sha256(sql.encode()).hexdigest()[:16]}"


class SynthSource:
    """The sources of a spec on a warehouse: run(sql) runs a statement, rows(sql) a query's rows; events: the
    events table every round writes into (quoted)."""

    def __init__(self, spec: synth_sql.Spec, events: str, run: Callable, rows: Callable):
        self.spec, self.events, self.run, self.rows = spec, events, run, rows

    def snapshot_jobs(self, done: set = frozenset()) -> list:
        """[(table, source index)] of every table with rows, every source, but the (table, prefix) folders in done."""
        sp = self.spec
        return [(t, i) for t in sp.tables if sp.rows[t] for i in range(len(sp.sources))
                if (t, sp.sources[i]) not in done]

    def write_snapshots(self, root: str, jobs: list, done: Callable | None = None) -> None:
        """Each job's snapshot file under root/<table>/<prefix>/, AT_ONCE at once, BATCH a batch; done([(table,
        prefix)]) after each batch (a master records it: a run cut short keeps the batches it wrote)."""
        sp = self.spec
        for b in range(0, len(jobs), BATCH):
            part = jobs[b:b + BATCH]
            with ThreadPoolExecutor(AT_ONCE) as pool:
                list(pool.map(lambda j: self.run(synth_sql.snapshot_sql(
                    sp, j[0], j[1], f"{root}/{j[0]}/{sp.sources[j[1]]}")), part))
            if done:
                done([(t, sp.sources[i]) for t, i in part])

    def snapshot_folders(self, root: str) -> set:
        """{(table, prefix)} of the folders under root that hold parquet (a listing: every file's path read)."""
        return {(r[0], r[1]) for r in self.rows(
            f"SELECT DISTINCT regexp_extract(_metadata.file_path, '/([^/]+)/[^/]+/[^/]+$', 1), regexp_extract("
            f"_metadata.file_path, '/([^/]+)/[^/]+$', 1) FROM read_files('{root}', format => 'binaryFile', "
            "recursiveFileLookup => true, pathGlobFilter => '*.parquet')")}

    def round(self, n: int, producer) -> None:
        """Round n's change events, every table and source, into the events table, and from it what the producer
        writes (ZerobusLog: rows of the change log; GatewayStaging: each gateway's change files)."""
        for q in synth_sql.round_sql(self.spec, n, self.events):
            self.run(q)
        producer.write(self, n)

    def so_far(self, n: int, landing: Landing | None = None) -> dict:
        """{source index: {table: {operation: events}}} of rounds 1 to n (landing: those landed once round n is
        written, Landing.landed_sql), a change-tracking table's as change tracking reports them (synth_sql.net_sql:
        each key's net change a round)."""
        ct = [t for t in self.spec.tables if self.spec.capture.get(t) == synth_sql.CT]
        where = landing.landed_sql(n) if landing else f"e.round <= {n}"
        q = f"SELECT src, tbl, operation, count(*) FROM {self.events} e WHERE {where}"
        if ct:
            q += (f" AND tbl NOT IN ({', '.join(synth_sql._lit(t) for t in ct)}) GROUP BY 1, 2, 3 UNION ALL "
                  f"SELECT src, tbl, operation, count(*) FROM ({synth_sql.net_sql(self.events, ct, upto=n)}) ")
        have: dict = {}
        for src, tbl, op, k in self.rows(q + " GROUP BY 1, 2, 3"):
            have.setdefault(int(src), {}).setdefault(tbl, {})[op] = int(k)
        return have

    def digests(self, spec_of: dict, tables: list, upto: int, checksum) -> dict:
        """{(table, prefix): (rows, digest)} of the expected state after round `upto`, every source (the digest check's
        source side), one UNION ALL for the tables; spec_of: checksum's spec a table, checksum: its module."""
        q = " UNION ALL ".join(
            f"SELECT '{t}' AS tbl, g, n_rows, digest FROM ("
            f"{checksum.query(spec_of[t], 'databricks', f'({synth_sql.expected_sql(self.spec, t, self.events, upto)}) e', by='_source')})"
            for t in tables)
        return {(r[0], r[1]): (int(r[2]), int(r[3] or 0)) for r in self.rows(q)}


@dataclass(frozen=True)
class Landing:
    """How a round's events land in the change log: through `producers` producers (a key's events in one: synth_sql.
    producer_sql), each its own commits and its partition number, the last of them `lag_rounds` rounds behind the
    others (0: balanced, every producer lands a round as it's written; more: skewed, a slow partition, task or node).
    With producers > 1 each producer lands a completeness mark per table after its batch (synth_sql.mark_sql)."""
    producers: int = 1
    lag_rounds: int = 0

    def __post_init__(self):
        if self.producers < 1 or self.lag_rounds < 0 or (self.lag_rounds and self.producers < 2):
            raise ValueError("Landing: producers >= 1, lag_rounds >= 0, a lag needs 2 producers or more")

    def batches(self, n: int) -> list:
        """[(round, producer)] that land when round n is written (producer None: one producer, no partition)."""
        if self.producers == 1:
            return [(n, None)]
        slow = self.producers - 1
        return [(n - self.lag_rounds if p == slow else n, p) for p in range(self.producers)
                if (n - self.lag_rounds if p == slow else n) >= 1]

    def marks(self, n: int) -> list:
        """[(round, producer)] of the completeness marks written with round n: each producer's at the last round it
        has landed, round 0 (just after the snapshot's position) for one that hasn't landed any yet, so a producer
        that hasn't sent anything still holds the complete position back (as a real one marks where it starts)."""
        if self.producers == 1:
            return []
        slow = self.producers - 1
        return [(max(n - self.lag_rounds, 0) if p == slow else n, p) for p in range(self.producers)]

    def landed_sql(self, n: int, alias: str = "e") -> str:
        """The events landed once round n is written, as a predicate on the events table."""
        if self.producers == 1 or not self.lag_rounds:
            return f"{alias}.round <= {n}"
        slow = f"{synth_sql.producer_sql(alias, self.producers)} = {self.producers - 1}"
        return f"({alias}.round <= {n - self.lag_rounds} OR ({alias}.round <= {n} AND NOT {slow}))"

    def complete(self, n: int) -> int:
        """The round a reader up to the complete position (the smallest of each producer's newest) has every event
        of, once round n is written: the state to check silver against."""
        return n - self.lag_rounds if self.producers > 1 else n


@dataclass(frozen=True)
class ZerobusLog:
    """A producer of synthetic sources that writes the change log directly, as Debezium's Zerobus sink does; landing:
    through how many producers, and how far behind the slow one is (Landing)."""
    log: str
    landing: Landing = Landing()

    def write(self, src: SynthSource, n: int) -> None:
        """What lands when round n is written: a statement a table and producer batch (every source in it), then each
        producer's marks, AT_ONCE at once."""
        L = self.landing
        jobs = [synth_sql.log_sql(src.spec, t, src.events, r, self.log, L.producers, p)
                for r, p in L.batches(n) for t in src.spec.tables]
        with ThreadPoolExecutor(AT_ONCE) as pool:
            list(pool.map(src.run, jobs))
        if L.producers > 1:
            marks = [synth_sql.mark_sql(src.spec, t, r, self.log, p) for r, p in L.marks(n) for t in src.spec.tables]
            with ThreadPoolExecutor(AT_ONCE) as pool:
                list(pool.map(src.run, marks))


class GatewayStaging:
    """A producer of synthetic sources as Lakeflow Connect gateways: each gateway's staging (its own folder, in its
    own volume) gets its sources' schema files and each round's change files, for its reader to land
    (land.gateway_keyed). gateways: {gateway: (its staging's root, [the source indexes it carries])}; put(path,
    bytes): writes a file (the Files API)."""

    def __init__(self, gateways: dict, put: Callable):
        self.gateways, self.put = gateways, put

    def setup(self, src: SynthSource) -> int:
        """Every table's schema file of every source, in its gateway's staging, AT_ONCE at once: how many."""
        files = [(f"{root}/{path}", text) for root, srcs in self.gateways.values() for i in srcs
                 for path, text in (synth_sql.gateway_schema(src.spec, t, i) for t in src.spec.tables)]
        with ThreadPoolExecutor(AT_ONCE) as pool:
            list(pool.map(lambda f: self.put(f[0], f[1].encode()), files))
        return len(files)

    def write(self, src: SynthSource, n: int) -> None:
        """Round n's change files: each gateway's, synth_sql.GATEWAY_TABLES_A_FILE tables a file (a statement), its
        sources' lines in it, AT_ONCE at once."""
        names, k = sorted(src.spec.tables), synth_sql.GATEWAY_TABLES_A_FILE
        jobs = [(names[i:i + k], root, srcs) for root, srcs in self.gateways.values() for i in range(0, len(names), k)]
        with ThreadPoolExecutor(AT_ONCE) as pool:
            list(pool.map(lambda j: src.run(synth_sql.gateway_sql(src.spec, j[0], src.events, n, j[2], j[1])), jobs))

    def keys(self, src: SynthSource, gateway: str) -> dict:
        """The gateway's keys as land.gateway_keys gives them from its schema files ({table id: [key column ids]}),
        from the spec (no read of its staging: its schema files are the spec's)."""
        from .land import gateway_keys
        return gateway_keys({(i, t): synth_sql.gateway_entry(src.spec, t, i) for i in self.gateways[gateway][1]
                             for t in src.spec.tables})


class Master:
    """A source master in <catalog>.<schema> (made by the caller): its volume of every spec's snapshot files,
    <key>/<table>/<prefix>/ (master_key), and its table of the folders written whole."""

    def __init__(self, at: str, run: Callable, rows: Callable):
        self.cat, self.sch = at.split(".")
        self.run, self.rows = run, rows

    def open(self, spec, model: str, sf) -> tuple:
        """(the master's folder for this spec, {(table, prefix)} already written there): its volume and done table
        made when missing. A folder counts once its batch was recorded (synth_done), not by its files: a write cut
        short leaves files that a later run writes again (INSERT OVERWRITE DIRECTORY)."""
        cat, sch = self.cat, self.sch
        self.run(f"CREATE VOLUME IF NOT EXISTS `{cat}`.`{sch}`.{MASTER_VOLUME} COMMENT 'zerobus_debezium "
                 "--synth-master: synthetic sources'' snapshot files, <key>/<table>/<prefix>/ (synth_source.master_key)'")
        self.run(f"CREATE TABLE IF NOT EXISTS `{cat}`.`{sch}`.{MASTER_DONE} (key STRING COMMENT 'The folder under the "
                 "volume: <model>-sf<sf>-<hash of the generating SQL>', tbl STRING COMMENT 'The table', prefix STRING "
                 "COMMENT 'The source (its destination prefix, the folder under the table)', at TIMESTAMP COMMENT "
                 "'When its files were written') COMMENT 'Each table-source folder of the synth volume that was written "
                 "whole'")
        key = master_key(spec, model, sf)
        done = {(r[0], r[1]) for r in self.rows(f"SELECT tbl, prefix FROM `{cat}`.`{sch}`.{MASTER_DONE} "
                                                f"WHERE key = '{key}'")}
        return f"/Volumes/{cat}/{sch}/{MASTER_VOLUME}/{key}", done

    def mark_done(self, root: str, folders: list) -> None:
        """The folders written whole into the master, recorded (one statement)."""
        key = root.rsplit("/", 1)[-1]
        vals = ", ".join(f"('{key}', '{t}', '{p}', current_timestamp())" for t, p in folders)
        self.run(f"INSERT INTO `{self.cat}`.`{self.sch}`.{MASTER_DONE} VALUES {vals}")
