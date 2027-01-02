"""bronze_landing.read_tables: an lfc_bronze landing's tables read for the record (each table's primary key and columns
through the landing's connection, one read per tenant schema). Offline: zerobus_debezium.remote_schema.columns is
replaced by a fake that answers per tenant schema.

    python3 -m unittest skills/lfc-flowthrough/tests/test_bronze_landing.py
"""
from __future__ import annotations

import os
import sys
import unittest
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "zerobus-debezium-test", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-medallion", "scripts"))
for _s in ("lfc-change-source", "lfc-log-silver", "lfc-routing"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", _s, "scripts"))

from lfc_change_source.contract import Position  # noqa: E402
from lfc_flowthrough import bronze_landing, bronze_schema  # noqa: E402
from zerobus_debezium import remote_schema  # noqa: E402,F401  (mock.patch resolves it by name)


def col(name, typ, pk=False):
    return {"name": name, "type": typ, "pk": pk, "default": ""}


def landing(tenants=("t016", "t017")):
    return SimpleNamespace(connection="robertlee-agsplit-p", database="fis", tenants=list(tenants))


def plan(tables=("security_2",), kind="sqlserver"):
    return SimpleNamespace(settings=SimpleNamespace(type=kind), tables=list(tables))


class ReadTables(unittest.TestCase):
    def fake(self, per_tenant, conns=None):
        def columns(session, engine, conn, database, schema, tables=None, pdb=""):
            self.assertEqual((engine, database), ("sqlserver", "fis"))
            self.assertEqual(conn, (conns or {}).get(schema, "robertlee-agsplit-p"))
            return per_tenant[schema]
        return mock.patch("zerobus_debezium.remote_schema.columns", side_effect=columns)

    def test_each_tenant_is_read_through_its_own_connection(self):
        cols = [col("id", "BIGINT", pk=True), col("name", "STRING")]
        tenants = [{"tenant": "t016", "connection": "conn-a", "database": "fis"},
                   {"tenant": "t017", "connection": "conn-b", "database": "fis"}]
        with self.fake({"t016": {"security_2": cols}, "t017": {"security_2": cols}},
                       conns={"t016": "conn-a", "t017": "conn-b"}):
            got = bronze_schema.read_tables(object(), plan(), landing(), tenants)
        self.assertEqual(got, {"security_2": {"keys": ["id"], "columns": {"id": "BIGINT", "name": "STRING"}}})

    def test_keys_and_columns_of_each_table_come_from_the_connection(self):
        cols = [col("id", "BIGINT", pk=True), col("name", "STRING")]
        with self.fake({"t016": {"security_2": cols}, "t017": {"security_2": cols}}):
            got = bronze_schema.read_tables(object(), plan(), landing())
        self.assertEqual(got, {"security_2": {"keys": ["id"], "columns": {"id": "BIGINT", "name": "STRING"}}})

    def test_another_source_type_is_refused(self):
        with self.assertRaisesRegex(ValueError, "its source must be one of sqlserver, not 'postgresql'"):
            bronze_schema.read_tables(object(), plan(kind="postgresql"), landing())

    def test_a_tenant_without_the_table_is_named(self):
        cols = [col("id", "BIGINT", pk=True)]
        with self.fake({"t016": {"security_2": cols}, "t017": {}}):
            with self.assertRaisesRegex(ValueError, "security_2: not in t017 through robertlee-agsplit-p"):
                bronze_schema.read_tables(object(), plan(), landing())

    def test_tenants_with_different_columns_are_refused(self):
        with self.fake({"t016": {"security_2": [col("id", "BIGINT", pk=True)]},
                        "t017": {"security_2": [col("id", "BIGINT", pk=True), col("x", "INT")]}}):
            with self.assertRaisesRegex(ValueError, "the tenants' columns differ"):
                bronze_schema.read_tables(object(), plan(), landing())

    def test_a_keyless_table_is_refused(self):
        cols = [col("name", "STRING")]
        with self.fake({"t016": {"security_2": cols}, "t017": {"security_2": cols}}):
            with self.assertRaisesRegex(ValueError, "security_2: no primary key"):
                bronze_schema.read_tables(object(), plan(), landing())



def record(tables=("security_2",)):
    """A record as deploy writes it for an lfc_bronze own landing (its tables read by read_tables)."""
    cols = {"id": "BIGINT", "name": "STRING"}
    return {"catalog": "cat", "control": "ctl", "silver": "silver", "log": "`cat`.`ctl`.`log`", "route": "lfc_bronze",
            "landing": "lfc_bronze", "history": False, "database": "fis", "tables": list(tables),
            "tenants": [{"tenant": "t016"}, {"tenant": "t017"}],
            "bronze": {"catalog": "bcat", "schema": "{tenant}_bronze", "pipelines": "existing", "continuous": True,
                       "tables": {t: {"keys": ["id"], "columns": cols} for t in tables}}}


class Land(unittest.TestCase):
    def setUp(self):
        from lfc_change_source.contract import Position
        self.at = Position("log_version", "9")
        self.both = {"t016.security_2": (5, 1), "t017.security_2": (5, 1)}

    def test_inputs_wait_until_every_tenant_is_started(self):
        from lfc_flowthrough import bronze_landing as bl
        with mock.patch("lfc_change_source.land.landed_versions", return_value={}):
            got = bl.inputs(object(), record())
        self.assertFalse(got["ready"])

    def test_a_tenant_started_alone_with_rows_in_the_log_is_refused(self):
        from lfc_flowthrough import bronze_landing as bl
        session = mock.MagicMock()
        session.sql.return_value.collect.return_value = [[3]]
        with mock.patch("lfc_change_source.land.landed_versions", return_value={"t016.security_2": (5, 1)}):
            with self.assertRaisesRegex(ValueError, "t017 has no start recorded while t016 has, and the log holds"):
                bl.inputs(session, record())

    def test_a_failed_partial_hydrate_is_hydrated_again(self):
        from lfc_flowthrough import bronze_landing as bl
        session = mock.MagicMock()
        session.sql.return_value.collect.return_value = [[0]]
        with mock.patch("lfc_change_source.land.landed_versions", return_value={"t016.security_2": (5, 1)}):
            self.assertEqual(bl.hydrated(session, record()), {"security_2": False})

    def test_inputs_are_the_gateway_route_shape_with_the_log_round_position(self):
        from lfc_change_source.contract import Position
        from lfc_flowthrough import bronze_landing as bl
        with mock.patch("lfc_change_source.land.landed_versions", return_value=self.both), \
                mock.patch("lfc_change_source.cdc_log.round_position", return_value=self.at):
            got = bl.inputs(object(), record())
        self.assertTrue(got["ready"])
        self.assertEqual(sorted(got["members"]["security_2"]), ["fis.t016", "fis.t017"])
        self.assertEqual([m.name for m in got["members"]["security_2"].values()], ["fis.t016", "fis.t017"])
        self.assertEqual(got["to"], {"fis.t016": self.at, "fis.t017": self.at})   # one number for the log, not bronze versions
        ex = got["extra"]["security_2"]
        self.assertEqual(ex["position"]["fis.t016"], Position("bronze_version", "0" * 20 + "1"))
        self.assertEqual(ex["snapshot_table"]["fis.t017"], "`cat`.`ctl`.`security_2__bronze_t017`")

    def test_land_hydrates_a_table_no_tenant_has_started_then_lands_it(self):
        from lfc_change_source.contract import Position
        from lfc_flowthrough import bronze_landing as bl
        with mock.patch("lfc_change_source.land.ensure_progress"), \
                mock.patch("lfc_change_source.land.landed_versions", return_value={}), \
                mock.patch("lfc_change_source.lfc_bronze.latest_commit", return_value=Position("delta_version", "7")), \
                mock.patch("lfc_change_source.land.bronze_hydrate", return_value=4) as hyd, \
                mock.patch("lfc_change_source.land.bronze", return_value=(3, [])) as lands:
            out = bl.land(object(), object(), record())
        self.assertEqual(hyd.call_args.args[1], "`cat`.`ctl`.`security_2__bronze_snapshot`")
        self.assertEqual(hyd.call_args.args[3], {"t016": 7, "t017": 7})
        self.assertEqual(lands.call_args.args[1:3], ("`cat`.`ctl`.`log`", "lfc_bronze"))
        self.assertEqual(out, {"security_2": {"rows": 3, "held": []}})

    def test_land_does_not_hydrate_a_table_already_started(self):
        from lfc_flowthrough import bronze_landing as bl
        with mock.patch("lfc_change_source.land.ensure_progress"), \
                mock.patch("lfc_change_source.land.landed_versions", return_value=self.both), \
                mock.patch("lfc_change_source.land.bronze_hydrate") as hyd, \
                mock.patch("lfc_change_source.land.bronze", return_value=(0, [])):
            bl.land(object(), object(), record())
        hyd.assert_not_called()

    def test_silver_writes_nothing_until_hydrated(self):
        from lfc_flowthrough import bronze_landing as bl
        with mock.patch("lfc_change_source.land.landed_versions", return_value={}), \
                mock.patch("lfc_flowthrough.applier.apply_round") as ran:
            out = bl.silver(object(), object(), record())
        ran.assert_not_called()
        self.assertIsNone(out["silver"])

    def test_silver_runs_the_applier_round_on_the_inputs(self):
        from lfc_flowthrough import bronze_landing as bl
        session = mock.MagicMock()
        with mock.patch("lfc_change_source.land.landed_versions", return_value=self.both), \
                mock.patch("lfc_change_source.cdc_log.round_position", return_value=self.at), \
                mock.patch("lfc_flowthrough.applier.apply_round", return_value={"silver_s": 1.5, "routes": {}, "moves": []}) as ran:
            out = bl.silver(object(), session, record())
        args, kw = ran.call_args
        self.assertEqual(args[1]["route"], "lfc_bronze")
        self.assertEqual(kw["history"], False)
        self.assertEqual(out["silver_s"], 1.5)
        self.assertTrue(any("CREATE OR REPLACE VIEW" in str(c.args[0]) for c in session.sql.call_args_list))


class BoundRoutes(unittest.TestCase):
    def test_a_bronze_landing_log_has_the_feed_the_version_bound_reads(self):
        from lfc_log_silver.flowthrough_config import BOUND_ROUTES, STAGED
        self.assertIn("lfc_bronze", BOUND_ROUTES)
        self.assertTrue(set(STAGED) <= set(BOUND_ROUTES))
        self.assertNotIn("debezium_zerobus", BOUND_ROUTES)



class Dispatch(unittest.TestCase):
    def test_the_job_runs_the_bronze_land_then_silver(self):
        from lfc_flowthrough import job
        with mock.patch("lfc_flowthrough.bronze_landing.land", return_value={"security_2": {}}) as land_, \
                mock.patch("lfc_flowthrough.bronze_landing.silver", return_value={"silver_s": 0}) as silver_:
            self.assertEqual(job.run(object(), object(), record(), "land"), {"land": {"security_2": {}}})
            self.assertEqual(job.run(object(), object(), record(), "silver"), {"silver_s": 0})
        land_.assert_called_once()
        silver_.assert_called_once()

    def test_a_bronze_landing_has_no_snapshots_step(self):
        from lfc_flowthrough import job
        with self.assertRaisesRegex(ValueError, "lfc_bronze: land or silver, not 'snapshots'"):
            job.run(object(), object(), record(), "snapshots")



class Example(unittest.TestCase):
    def test_the_example_config_plans_with_no_refusal_and_its_two_jobs(self):
        import yaml
        from lfc_flowthrough import deploy as dp
        from lfc_log_silver import flowthrough_plan as fp
        path = os.path.join(HERE, "..", "examples", "bronze-own-landing.yaml")
        with open(path) as fh:
            p = fp.plan(yaml.safe_load(fh), epoch=1)
        self.assertEqual(dp.refusals(p), [])
        self.assertEqual([what for what, _, _ in dp.job_plan(p)], ["land", "silver"])



class RealSilverPath(unittest.TestCase):
    """The bound's group SQL for a bronze landing, generated by silver's own code with nothing in it replaced: the members
    from inputs(), grouped as the applier groups them (flowthrough._keyed, GroupLog.of), their floors from the extra
    positions by destination, the round's `to`. Only the log reads (landed_versions, round_position) are answered."""

    def test_the_bound_group_sql_takes_the_sequence_floor_and_the_log_round_position(self):
        from lfc_change_source.group_log import GroupLog
        from lfc_flowthrough import bronze_landing as bl
        from lfc_log_silver import flowthrough, silver
        with mock.patch("lfc_change_source.land.landed_versions",
                        return_value={"t016.security_2": (5, 1), "t017.security_2": (5, 1)}), \
                mock.patch("lfc_change_source.cdc_log.round_position", return_value=Position("log_version", "9")):
            got = bl.inputs(object(), record())
        members = got["members"]["security_2"]
        grp = flowthrough._keyed({"security_2": GroupLog.of(members)})["security_2"]
        floors = {m.destination: got["extra"]["security_2"]["position"][k] for k, m in members.items()}
        q = silver.shared_changes_sql([grp], None, got["to"], floors)
        self.assertIn("_commit_version <= 9", q)
        self.assertIn("'" + "0" * 20 + "1'", q)                                   # the floor, as text
        self.assertIn("t016.security_2", q)


class Removal(unittest.TestCase):
    def test_the_bronze_artifacts_live_in_the_control_schema_that_remove_drops(self):
        """apply makes the change log and the control schema; land makes the hydrated snapshots, the members' views and
        the progress table (<log>__bronze), none recorded. remove --delete drops the control schema with CASCADE when
        apply made it, so all of them go with it: they must stay in that schema."""
        from lfc_change_source import land
        from lfc_flowthrough import bronze_landing as bl
        d = record()
        control = f"`{d['catalog']}`.`{d['control']}`"
        for name in (bl.snapshot_fq(d, "security_2"), bl.member_view(d, "security_2", "t016"),
                     land.bronze_progress(d["log"])):
            self.assertTrue(name.startswith(control + "."), name)


if __name__ == "__main__":
    unittest.main()
