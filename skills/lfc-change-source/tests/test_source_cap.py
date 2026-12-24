"""source_cap: one cap a source, shared by every caller; reads in parallel, results in order, failures after all end."""
import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from lfc_change_source import source_cap


class Peak:
    """fn for each(): sleeps a little, counting the most calls running at once."""
    def __init__(self):
        self.now = self.most = 0
        self.lock = threading.Lock()

    def __call__(self, x):
        with self.lock:
            self.now += 1
            self.most = max(self.most, self.now)
        time.sleep(0.02)
        with self.lock:
            self.now -= 1
        return x * 10


class SourceCapTest(unittest.TestCase):
    def test_parallel_up_to_the_cap_in_order(self):
        source_cap.limit("t-one", 4)
        peak = Peak()
        self.assertEqual(source_cap.each("t-one", range(20), peak), [x * 10 for x in range(20)])
        self.assertEqual(peak.most, 4)

    def test_callers_on_one_source_share_its_cap(self):
        # 3 sources' snapshots at once on one server: 3 callers of each(), together never above the cap
        source_cap.limit("t-shared", 5)
        peak = Peak()
        callers = [threading.Thread(target=source_cap.each, args=("t-shared", range(12), peak)) for _ in range(3)]
        for c in callers:
            c.start()
        for c in callers:
            c.join()
        self.assertEqual(peak.most, 5)

    def test_sources_keep_caps_of_their_own(self):
        source_cap.limit("t-a", 2)
        source_cap.limit("t-b", 3)
        pa, pb = Peak(), Peak()
        ta = threading.Thread(target=source_cap.each, args=("t-a", range(10), pa))
        ta.start()
        source_cap.each("t-b", range(10), pb)
        ta.join()
        self.assertEqual((pa.most, pb.most), (2, 3))

    def test_a_failure_after_every_call_ends(self):
        done = []

        def fn(x):
            if x == 0:
                raise RuntimeError("table 0")
            time.sleep(0.01)
            done.append(x)
        with self.assertRaisesRegex(RuntimeError, "table 0"):
            source_cap.each("t-fail", range(6), fn)
        self.assertEqual(sorted(done), [1, 2, 3, 4, 5])

    def test_default_and_share(self):
        self.assertEqual(source_cap.cap("t-never-set"), source_cap.DEFAULT)
        source_cap.limit("t-share", 8)
        self.assertEqual([source_cap.share("t-share", n) for n in (1, 3, 8, 20)], [8, 2, 1, 1])
        self.assertEqual(source_cap.each("t-empty", [], lambda x: x), [])


if __name__ == "__main__":
    unittest.main()
