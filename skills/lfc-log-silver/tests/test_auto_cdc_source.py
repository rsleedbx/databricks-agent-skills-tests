"""pipelines/auto_cdc_from_log.py run offline: a fake pipeline session (spark.conf, readStream) and a fake
pyspark.pipelines record the views, tables and flows the source defines from an auto cdc lists file, and each
view's reads (table, where, columns), for a source's entry and a table group's (n:1)."""
import json
import os
import runpy
import sys
import tempfile
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCE = os.path.join(HERE, "..", "scripts", "pipelines", "auto_cdc_from_log.py")
PACKAGE = os.path.join(HERE, "..", "..", "lfc-change-source", "scripts")


class Frame:
    """A streaming DataFrame's calls, recorded (columns: the files' columns, None: not known)."""
    COLUMNS: dict = {}

    def __init__(self, table, calls):
        self.table, self.calls = table, calls
        self.columns = Frame.COLUMNS.get(table)

    def option(self, *_):
        return self

    def where(self, cond):
        self.calls.append(("where", self.table, cond))
        return self

    def selectExpr(self, *cols):
        self.calls.append(("select", self.table, cols))
        return self

    def unionByName(self, other, **_):
        return self


def define(entries: list, extra: dict | None = None) -> tuple:
    """(the pipeline's definitions, each view's reads) from these auto cdc lists entries (extra: more of the
    pipeline's configuration)."""
    defs, reads = [], []
    dp = types.SimpleNamespace(
        view=lambda name: lambda fn: defs.append(("view", name, fn)),
        create_streaming_table=lambda name, **k: defs.append(("table", name, k)),
        create_auto_cdc_flow=lambda **k: defs.append(("flow", k["name"], k)))
    stream = types.SimpleNamespace(option=lambda *a: stream, table=lambda t: Frame(t, reads),
                                   format=lambda *a: stream, load=lambda path: Frame(f"files:{path}", reads))
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "tables.json")
        with open(path, "w") as f:
            json.dump(entries, f)
        conf = {"cdc.package": PACKAGE, "cdc.logs": "`c`.`s`.`log`", "cdc.tables": path, **(extra or {})}
        spark = types.SimpleNamespace(conf=types.SimpleNamespace(get=conf.get), readStream=stream)
        mods = {"pyspark": types.ModuleType("pyspark")}
        mods["pyspark"].pipelines = dp
        old = {k: sys.modules.get(k) for k in mods}
        sys.modules.update(mods)
        try:
            runpy.run_path(SOURCE, init_globals={"spark": spark})
        finally:
            for k, v in old.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v
    for kind, _, fn in defs:
        if kind == "view":
            fn()   # a view's reads happen when the pipeline resolves it
    return defs, reads


ENTRY = {"target": "t", "keys": ["id"], "exprs": ["value:after:id::INT AS id"], "seq": "value:source:lsn::BIGINT",
         "seq_type": "BIGINT", "logs": ["`c`.`s`.`log`"]}


class AutoCdcSource(unittest.TestCase):
    def test_a_sources_entry_reads_its_destination_and_its_snapshot_at_its_position(self):
        defs, reads = define([{**ENTRY, "destination": "p1.d.s1.t",
                               "snapshot": {"table": "`c`.`snap`.`t`", "columns": ["id"], "position": "7"}}])
        self.assertEqual([n for k, n, _ in defs if k == "flow"], ["t_changes", "t_snapshot"])
        self.assertIn(("where", "`c`.`s`.`log`", "destination = 'p1.d.s1.t' AND operation <> 'resolved'"), reads)
        snap = next(c for k, t, c in reads if k == "select" and t == "`c`.`snap`.`t`")
        self.assertIn("named_struct('v', CAST(nullif('7', '') AS BIGINT), 'o', 0) AS _seq", snap)

    def test_a_table_groups_entry_reads_every_member_and_each_rows_position(self):   # n:1, a shared snapshot
        pos = "try_element_at(map('p1.d.s1', 5, 'p2.d.s2', 4), `_source`)"
        defs, reads = define([{**ENTRY, "destinations": ["p1.d.s1.t", "p2.d.s2.t"], "keys": ["_source", "id"],
                               "snapshot": {"table": "`c`.`snaps`.`t`", "columns": ["_source", "id"], "exprs": None,
                                            "where": "`_source` IN ('p1.d.s1', 'p2.d.s2')", "position_sql": pos}}])
        self.assertEqual([n for k, n, _ in defs if k == "flow"], ["t_changes", "t_snapshot"])
        self.assertIn(("where", "`c`.`s`.`log`",
                       "destination IN ('p1.d.s1.t', 'p2.d.s2.t') AND operation <> 'resolved'"), reads)
        self.assertIn(("where", "`c`.`snaps`.`t`", "`_source` IN ('p1.d.s1', 'p2.d.s2')"), reads)
        snap = next(c for k, t, c in reads if k == "select" and t == "`c`.`snaps`.`t`")
        self.assertIn(f"named_struct('v', CAST({pos} AS BIGINT), 'o', 0) AS _seq", snap)

    def test_a_log_partitioned_by_table_is_read_by_its_partition(self):   # the stream skips the other tables' files
        group = {**ENTRY, "destinations": ["p1.d.s1.t", "p2.d.s2.t"], "keys": ["_source", "id"]}
        _, reads = define([group], {"cdc.log_partition": "table_name"})
        self.assertIn(("where", "`c`.`s`.`log`", "table_name = 't' AND destination IN ('p1.d.s1.t', 'p2.d.s2.t') "
                                                 "AND operation <> 'resolved'"), reads)
        _, reads = define([{**ENTRY, "destination": "p1.d.s1.t"}], {"cdc.log_partition": "table_name"})
        self.assertIn(("where", "`c`.`s`.`log`", "table_name = 't' AND destination = 'p1.d.s1.t' "
                                                 "AND operation <> 'resolved'"), reads)


    def test_a_staging_snapshot_reads_each_members_files_at_each_rows_cursor(self):
        snap = {"staging": [{"path": "/Volumes/c/s/gw1/snapshot/u1/", "source": "db.t1",
                             "columns": [["c1", "id"], ["c2", "name"]]},
                            {"path": "/Volumes/c/s/gw2/snapshot/u2/", "source": "db.t2",
                             "columns": [["d1", "id"], ["d2", "name"]]}],
                "columns": ["_source", "id", "name"], "position_sql": "nullif(__sequence, '')",
                "exprs": ["CAST(`_source` AS STRING) AS `_source`", "CAST(`id` AS INT) AS `id`",
                          "CAST(`name` AS STRING) AS `name`"]}
        defs, reads = define([{**ENTRY, "destinations": ["db.t1.trade", "db.t2.trade"], "keys": ["_source", "id"],
                               "seq_type": "STRING", "snapshot": snap}])
        self.assertEqual([n for k, n, _ in defs if k == "flow"], ["t_changes", "t_snapshot"])
        files = [r for r in reads if r[1].startswith("files:")]
        self.assertEqual([r[1] for r in files if r[0] == "select" and "`c1` AS `id`" in r[2]],
                         ["files:/Volumes/c/s/gw1/snapshot/u1/"])
        self.assertIn("'db.t2' AS `_source`", next(r[2] for r in files if r[1].endswith("/u2/")))
        last = [r[2] for r in reads if r[0] == "select" and any("named_struct" in c for c in r[2])
                and "CAST(`id` AS INT) AS `id`" in r[2]]
        self.assertTrue(any("named_struct('v', CAST(nullif(__sequence, '') AS STRING), 'o', 0) AS _seq" in c
                            for c in last[0]), last)
        self.assertFalse([r for r in reads if r[1] == "`c`.`snap`.`t`"])   # no Delta copy read
        Frame.COLUMNS = {"files:/Volumes/c/s/gw1/snapshot/u1/": ["c1", "__sequence"]}   # c2 added after it
        try:
            _, reads = define([{**ENTRY, "destinations": ["db.t1.trade"], "keys": ["_source", "id"],
                                "seq_type": "STRING", "snapshot": {**snap, "staging": snap["staging"][:1]}}])
        finally:
            Frame.COLUMNS = {}
        sel = next(r[2] for r in reads if r[1].endswith("/u1/") and r[0] == "select")
        self.assertEqual(sel[:2], ("`c1` AS `id`", "NULL AS `name`"))


class GatewayStaging(unittest.TestCase):
    def test_a_gateway_root_log_reads_the_staging_not_a_table(self):
        from unittest import mock

        from lfc_change_source import autoloader
        seen = []
        fake = lambda spark, root, name, **k: seen.append((root, name)) or Frame(f"staging:{root}", reads)  # noqa: E731
        reads = []
        with mock.patch.object(autoloader, "gateway_stream", fake):
            _, got = define([{**ENTRY, "destination": "db.t1.trade",
                              "logs": [{"gateway_root": "/Volumes/c/s/gw1", "gateway": "gw1"}]}])
        self.assertEqual(seen, [("/Volumes/c/s/gw1", "gw1")])
        self.assertIn(("where", "staging:/Volumes/c/s/gw1", "destination = 'db.t1.trade' AND operation <> 'resolved'"),
                      reads)
        self.assertFalse([r for r in got if r[1] == "`c`.`s`.`log`"])   # no landed log read

    def test_staging_skips_the_partition_filter_and_refuses_replays(self):
        from unittest import mock

        from lfc_change_source import autoloader
        reads = []
        fake = lambda spark, root, name, **k: Frame(f"staging:{root}", reads)  # noqa: E731
        gw = {"gateway_root": "/Volumes/c/s/gw1", "gateway": "gw1", "keys": {"u1": ["c1"]}}
        with mock.patch.object(autoloader, "gateway_stream", fake):
            _, got = define([{**ENTRY, "destination": "db.t1.trade", "logs": [gw, "`c`.`s`.`log`"]}],
                            extra={"cdc.log_partition": "tbl"})
            self.assertIn(("where", "staging:/Volumes/c/s/gw1",
                           "destination = 'db.t1.trade' AND operation <> 'resolved'"), reads)
            self.assertIn(("where", "`c`.`s`.`log`",
                           "tbl = 'trade' AND destination = 'db.t1.trade' AND operation <> 'resolved'"), got)
            with self.assertRaisesRegex(ValueError, "replays_s 30 with a gateway_root log"):
                define([{**ENTRY, "destination": "db.t1.trade", "logs": [gw], "replays_s": 30, "history": "h"}])


if __name__ == "__main__":
    unittest.main()
