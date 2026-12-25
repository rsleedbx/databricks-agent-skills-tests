"""route.login_password: --user's password from a file, an environment variable or the database's container, offline.

    python3 -m unittest skills/zerobus-debezium-test/tests/test_login_password.py
"""
import os
import sys
import tempfile
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from zerobus_debezium import route  # noqa: E402


def args(**kw):
    a = dict(password_file=None, password_env=None, password_container_env=None, admin_key="~/.ssh/k", owner=None)
    a.update(kw)
    return types.SimpleNamespace(**a)


class LoginPassword(unittest.TestCase):
    def test_file(self):
        with tempfile.NamedTemporaryFile("w", suffix=".pw", delete=False) as f:
            f.write("s3cret\n")
        try:
            self.assertEqual(route.login_password(args(password_file=f.name), None), "s3cret")
        finally:
            os.unlink(f.name)

    def test_env(self):
        with mock.patch.dict(os.environ, {"DBZ_PW": "from-env"}):
            self.assertEqual(route.login_password(args(password_env="DBZ_PW"), None), "from-env")

    def test_env_unset_stops_with_its_name(self):
        with mock.patch.dict(os.environ, {}, clear=True), self.assertRaises(SystemExit) as e:
            route.login_password(args(password_env="DBZ_PW"), None)
        self.assertIn("DBZ_PW", str(e.exception))

    def test_container(self):
        slot = types.SimpleNamespace(container=lambda cmd, key, owner: "in-container\n" if "INFORMIX_PW" in cmd else "")
        self.assertEqual(route.login_password(args(password_container_env="INFORMIX_PW"), slot), "in-container")

    def test_none_given(self):
        with self.assertRaises(SystemExit) as e:
            route.login_password(args(), None)
        self.assertIn("--password-env", str(e.exception))


if __name__ == "__main__":
    unittest.main()
