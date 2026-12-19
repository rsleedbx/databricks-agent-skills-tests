"""calibrate: SQL Server's capture job calibration against a recorded source (no VM)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from zerobus_debezium import calibrate  # noqa: E402


class Source:
    """A recorded source: the job's setting as the last sp_cdc_change_job left it; each burst fully captured."""

    def __init__(self, running="1"):
        self.calls, self.setting, self.running = [], "500,10,5", running

    def __call__(self, text):
        self.calls.append(text)
        if "sp_cdc_change_job" in text:
            mt, ms, poll = (text.split(f"@{k} = ", 1)[1].split(",", 1)[0].split(";", 1)[0]
                            for k in ("maxtrans", "maxscans", "pollinginterval"))
            self.setting = f"{mt},{ms},{poll}"
        if "FROM msdb.dbo.cdc_jobs" in text:
            mt, ms, poll = self.setting.split(",")
            return f"maxtrans\tmaxscans\tcontinuous\tpollinginterval\trunning\n{mt}\t{ms}\t1\t{poll}\t{self.running}\n"
        if "WAITFOR DELAY '00:00:00.200'" in text:
            rows = int(text.split(" - @base < ", 1)[1].split(" ", 1)[0])
            return f"\t\t\t\n2.0\t{rows / 100}\t{rows}\t3\n"
        return ""


class Capture(unittest.TestCase):
    def test_each_setting_then_put_back(self):
        src = Source()
        rows = calibrate.capture(src, [("big", "5000,100,0")], ["D1000", "R1000"], log=lambda _: None,
                                 sleep=lambda _: None)
        got = {r.get("burst"): r for r in rows if "burst" in r}
        self.assertEqual((got["D1000"]["rows"], got["D1000"]["tx_per_s"]), (5000, 100.0))
        self.assertEqual((got["R1000"]["rows"], got["R1000"]["tx_per_s"]), (6000, 83.3))   # 5,000 tx in 6,000 rows
        self.assertEqual(next(r for r in rows if r.get("setting") == "big" and "got" in r)["got"], "5000,100,0")
        self.assertEqual(rows[-1], {"measure": "after", "setting": "500,10,5", "running": True, "wanted": "500,10,5"})
        self.assertIn("lfcburst.' + @n", next(c for c in src.calls if "CREATE SCHEMA" in c))
        self.assertTrue(src.calls[-3].startswith("DECLARE @n sysname"))           # the scratch schema dropped, then
        self.assertIn("@maxtrans = 500, @maxscans = 10, @pollinginterval = 5", src.calls[-2])   # the job put back
        self.assertFalse(any("COUNT(*) FROM lfcburst" in c or "COUNT(*) FROM cdc.lfcburst" in c for c in src.calls))

    def test_cleanup_runs_every_step_when_one_fails(self):
        src = Source()

        def flaky(text):
            if "DROP SCHEMA" in text and any("WAITFOR DELAY '00:00:00.200'" in c for c in src.calls):
                src(text)
                raise RuntimeError("sqlcmd: the drop failed")
            return src(text)
        with self.assertRaisesRegex(RuntimeError, "the drop failed"):
            calibrate.capture(flaky, [("big", "5000,100,0")], ["A"], log=lambda _: None, sleep=lambda _: None)
        self.assertEqual(src.setting, "500,10,5")                                 # the job still put back

    def test_a_setting_that_does_not_read_back_stops_it(self):
        src = Source()
        real = src.__call__

        def stuck(text):
            out = real(text)
            if "sp_cdc_change_job" in text and "5000" in text:
                src.setting = "500,10,5"                                          # the change never took
                return real("SELECT 1 FROM msdb.dbo.cdc_jobs")
            return out
        with self.assertRaisesRegex(RuntimeError, "not 5000,100,0 and running"):
            calibrate.capture(stuck, [("big", "5000,100,0")], ["A"], log=lambda _: None, sleep=lambda _: None)

    def test_refused_when_the_job_is_not_running(self):
        with self.assertRaisesRegex(RuntimeError, "start it first"):
            calibrate.capture(Source(running="0"), [], ["A"], log=lambda _: None)

    def test_settings_parsed(self):
        self.assertEqual(calibrate.parse_settings(["a:1,2,3"]), [("a", "1,2,3")])
        with self.assertRaises(SystemExit):
            calibrate.parse_settings(["a:1,2"])


if __name__ == "__main__":
    unittest.main()
