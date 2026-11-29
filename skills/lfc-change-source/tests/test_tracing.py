"""tracing off (no start()): spans are no-ops and need no package; child() runs fn under the caller's context."""
import contextvars
import os
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from lfc_change_source import tracing  # noqa: E402

V = contextvars.ContextVar("v", default="none")


class Off(unittest.TestCase):
    def test_spans_are_no_ops(self):
        with tracing.root("r"), tracing.span("s", x=1):
            tracing.note(a=1)

        @tracing.traced(lambda a: f"n-{a}")
        def f(a):
            return a + 1
        self.assertEqual(f(1), 2)

    def test_child_runs_under_the_callers_context(self):
        V.set("caller")
        fn = tracing.child(lambda: V.get())
        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(list(pool.map(lambda _: fn(), range(3))), ["caller"] * 3)   # one copy a call: no clash


if __name__ == "__main__":
    unittest.main()
