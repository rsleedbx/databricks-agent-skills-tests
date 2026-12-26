"""lfc_disk_guard: settings, the .ldf list, container rows and the read-only report (no podman, no real disk use)."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import lfc_disk_guard as g  # noqa: E402


def proc(out="", rc=0):
    return subprocess.CompletedProcess([], rc, stdout=out, stderr="")


class DiskGuard(unittest.TestCase):
    def test_settings_defaults_and_file(self):
        self.assertEqual(g.settings("/nonexistent")["THRESHOLD"], "80")
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write("THRESHOLD=50\nOTHER=x\n")
        cfg = g.settings(f.name)
        os.unlink(f.name)
        self.assertEqual((cfg["THRESHOLD"], cfg["WATCH"]), ("50", "/var/lib/containers"))
        self.assertNotIn("OTHER", cfg)

    def test_largest_ldf_sorted_and_only_ldf(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/a/data")
            for name, size in (("a/data/fis_log.ldf", 300), ("a/data/t1_log.LDF", 100), ("a/data/fis.mdf", 900)):
                Path(d, name).write_bytes(b"x" * size)
            got = g.largest_ldf(d)
        self.assertEqual([s for s, _ in got], [300, 100])

    def test_sql_containers_by_image(self):
        out = "rl-agsplit-p mcr.microsoft.com/mssql/server:2022-latest\njfs-redis docker.io/library/redis:7\n"
        self.assertEqual(g.sql_containers(lambda *a, **k: proc(out)), ["rl-agsplit-p"])

    def test_container_logs_rows_and_unreadable(self):
        rows = g.container_logs("c", lambda *a, **k: proc("fis LOG_BACKUP 73000\n\n"))
        self.assertEqual(len(rows), 1)
        self.assertIn("LOG_BACKUP", rows[0])
        self.assertIn("not readable", g.container_logs("c", lambda *a, **k: proc("", 1))[0])

    def test_password_stays_in_the_container(self):
        self.assertIn('"$MSSQL_SA_PASSWORD"', g.SQLCMD)   # expanded by the container's bash, not the host

    def test_usage_on_a_bad_argument(self):
        self.assertEqual(g.main(["--delete"]), 2)


if __name__ == "__main__":
    unittest.main()
