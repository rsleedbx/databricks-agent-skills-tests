"""lfc_change_source.jobs offline: the runs list read across pages, and a workspace path's existence.

    python3 -m unittest skills/lfc-change-source/tests/test_jobs.py
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for s in ("lfc-change-source", "lfc-rest"):
    sys.path.insert(0, os.path.join(HERE, "..", "..", s, "scripts"))
from lfc_change_source import jobs  # noqa: E402
from lfc_rest import Rest  # noqa: E402


class Fake(Rest):
    """A Rest whose GET answers from a list of pages (the runs list) or raises the API's not-found."""

    def __init__(self, pages=(), missing=()):
        self.calls, self._pages, self.missing = [], list(pages), set(missing)

    def get(self, url, /, **q):
        self.calls.append((url, q))
        if url.endswith("get-status"):
            if q["path"] in self.missing:
                raise RuntimeError("RESOURCE_DOES_NOT_EXIST: Path doesn't exist")
            return {"path": q["path"]}
        return self._pages.pop(0)


class Jobs(unittest.TestCase):
    def test_runs_reads_every_page(self):
        api = Fake([{"runs": [{"run_id": 1}], "next_page_token": "t"}, {"runs": [{"run_id": 2}]}])
        self.assertEqual([r["run_id"] for r in jobs.runs(api, active_only="true")], [1, 2])
        self.assertEqual(api.calls[1][1]["page_token"], "t")
        api = Fake([{"runs": [{"run_id": 1}, {"run_id": 3}], "next_page_token": "t"}])
        self.assertEqual([r["run_id"] for r in jobs.runs(api, limit=1)], [1])   # the limit stops it

    def test_pause_only_a_scheduled_job(self):
        from unittest import mock
        api = mock.MagicMock()
        api.get.return_value = {"settings": {"schedule": {"quartz_cron_expression": "0 0/5 * * * ?", "timezone_id": "UTC"}}}
        self.assertTrue(jobs.pause(api, 7))
        body = api.post.call_args.args[1]
        self.assertEqual((body["job_id"], body["new_settings"]["schedule"]["pause_status"]), (7, "PAUSED"))
        api = mock.MagicMock()
        api.get.return_value = {"settings": {}}
        self.assertFalse(jobs.pause(api, 7))
        api.post.assert_not_called()

    def test_path_exists(self):
        api = Fake(missing={"/w/no"})
        self.assertTrue(jobs.path_exists(api, "/w/yes"))
        self.assertFalse(jobs.path_exists(api, "/w/no"))


if __name__ == "__main__":
    unittest.main()
