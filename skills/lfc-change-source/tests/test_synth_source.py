"""synth_source offline: the driver's statements and reads, through run and rows given as plain callables."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

from lfc_change_source import synth_source as ss
from lfc_change_source import synth_sql

COLS = [{"name": "id", "type": "long", "primary_key": True}, {"name": "tier", "type": "string"}]


class SynthSourceTest(unittest.TestCase):
    def setUp(self):
        self.ran, self.answers = [], {}
        spec = synth_sql.Spec({"a": COLS, "b": COLS, "none": COLS}, {"a": 5, "b": 3, "none": 0}, ["p1", "p2"])
        self.src = ss.SynthSource(spec, "`c`.`s`._synth_events", run=self.ran.append,
                                  rows=lambda q: self.answers.get(q.split()[1], []))

    def test_snapshot_jobs_are_every_table_with_rows_every_source_but_the_written(self):
        self.assertEqual(self.src.snapshot_jobs(), [("a", 0), ("a", 1), ("b", 0), ("b", 1)])
        self.assertEqual(self.src.snapshot_jobs({("a", "p2"), ("b", "p1")}), [("a", 0), ("b", 1)])

    def test_snapshots_are_written_under_the_root_and_each_batch_recorded(self):
        marked = []
        old = ss.BATCH
        ss.BATCH = 3
        try:
            self.src.write_snapshots("/Volumes/c/s/v", self.src.snapshot_jobs(), marked.append)
        finally:
            ss.BATCH = old
        self.assertEqual(sorted(q.split("'")[1] for q in self.ran),
                         [f"/Volumes/c/s/v/{t}/{p}" for t in "ab" for p in ("p1", "p2")])
        self.assertEqual(marked, [[("a", "p1"), ("a", "p2"), ("b", "p1")], [("b", "p2")]])

    def test_a_round_is_its_events_then_a_log_insert_a_table(self):
        self.src.round(1, "`c`.`s`.cdc_log")
        self.assertEqual(self.ran[:len(synth_sql.round_sql(self.src.spec, 1, self.src.events))],
                         synth_sql.round_sql(self.src.spec, 1, self.src.events))
        logs = [q for q in self.ran if q.startswith("INSERT INTO `c`.`s`.cdc_log")]
        self.assertEqual(len(logs), 3)   # every table, every source in each

    def test_so_far_is_each_sources_events_by_table_and_operation(self):
        self.answers["src,"] = [(0, "a", "create", 3), (0, "a", "update", 2), (1, "b", "delete", 1)]
        self.assertEqual(self.src.so_far(2), {0: {"a": {"create": 3, "update": 2}}, 1: {"b": {"delete": 1}}})

    def test_a_master_records_folders_under_its_key(self):
        ran = []
        m = ss.Master("c.masters", ran.append, lambda q: [("a", "p1")])
        root, done = m.open(self.src.spec, "tpce", 0.001)
        self.assertEqual(root, f"/Volumes/c/masters/synth/{ss.master_key(self.src.spec, 'tpce', 0.001)}")
        self.assertEqual(done, {("a", "p1")})
        m.mark_done(root, [("b", "p2")])
        self.assertIn(f"('{root.rsplit('/', 1)[-1]}', 'b', 'p2', current_timestamp())", ran[-1])


if __name__ == "__main__":
    unittest.main()
