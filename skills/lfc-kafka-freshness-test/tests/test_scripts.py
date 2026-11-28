"""connection.py and pipeline.py offline: a fake Rest answers (it logs every call and the request body; a connection that
exists when `exists` is set). Checks that a Kafka source contract (source_json) gives the bootstrap, user, password file
and topic; that the password goes into the request body; that a contract of another engine is refused; that nothing is
created without --apply; and that --topic wins over the contract."""
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lfc-rest", "scripts"))

import connection
import pipeline
from lfc_rest import Rest


class Fake:
    """A Rest whose calls are recorded: self.calls = [(method, path, body)]."""

    def __init__(self, exists=False):
        self.calls = []
        self.exists = exists
        self.rest = Rest(self.do, name="fake", host="https://fake.example")

    def do(self, method, path, query, body, **kw):
        self.calls.append((method, path, body))
        if method == "GET" and path.startswith("/api/2.1/unity-catalog/connections/"):
            if self.exists:
                return {"connection_type": "KAFKA", "options": {"bootstrap_servers": "x:9093"}}
            raise Exception("RESOURCE_DOES_NOT_EXIST: connection not found")
        if method == "POST" and path == "/api/2.1/unity-catalog/connections":
            return {"name": body["name"], "connection_type": "KAFKA", "options": body["options"]}
        if method == "POST" and path == "/api/2.0/pipelines":
            return {"pipeline_id": "p1"}
        return {}

    def made(self):
        return [c for c in self.calls if c[0] == "POST"]


class KafkaScripts(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        t = self.tmp.name
        self.pw = os.path.join(t, "ns1.pw")
        with open(self.pw, "w") as f:
            f.write("Endpoint=sb://ns1/;SharedAccessKeyName=r;SharedAccessKey=fakekey\n")
        os.chmod(self.pw, 0o600)
        self.source = os.path.join(t, "ns1.source.json")
        with open(self.source, "w") as f:
            json.dump({"contract": 1, "engine": "kafka", "name": "ns1", "host": "ns1.servicebus.windows.net",
                       "port": 9093, "user": "$ConnectionString", "topic": "t1", "password_file": "ns1.pw"}, f)
        self.pg = os.path.join(t, "pg.json")
        with open(self.pg, "w") as f:
            json.dump({"contract": 1, "engine": "postgres", "host": "h", "port": 5432, "user": "u"}, f)
        self.env = mock.patch.dict(os.environ, {"DIAGRAM": "0", "SOURCE_JSON": ""})
        self.env.start()

    def tearDown(self):
        self.env.stop()
        self.tmp.cleanup()

    def run_main(self, module, argv, api):
        out = io.StringIO()
        with redirect_stdout(out):
            rc = module.main(argv, api=api.rest)
        return rc, out.getvalue()

    def test_connection_plan_from_source_json(self):
        api = Fake()
        rc, out = self.run_main(connection, ["c1", "--source-json", self.source], api)
        self.assertEqual(rc, 0)
        self.assertIn("bootstrap ns1.servicebus.windows.net:9093, SASL PLAIN, user $ConnectionString, password from "
                      + self.pw, out)
        self.assertEqual(api.made(), [])

    def test_connection_apply_password_in_body_only(self):
        api = Fake()
        rc, out = self.run_main(connection, ["c1", "--source-json", self.source, "--apply"], api)
        posts = api.made()
        self.assertEqual(rc, 0)
        self.assertEqual(len(posts), 1)
        body = posts[0][2]
        with open(self.pw) as f:
            self.assertEqual(body["options"]["password"], f.read().rstrip("\n"))
        self.assertEqual(body["options"]["bootstrap_servers"], "ns1.servicebus.windows.net:9093")
        self.assertNotIn("fakekey", out)

    def test_connection_existing_is_left_as_it_is(self):
        api = Fake(exists=True)
        rc, out = self.run_main(connection, ["c1", "--source-json", self.source, "--apply"], api)
        self.assertEqual(rc, 0)
        self.assertIn("left as it is", out)
        self.assertEqual(api.made(), [])

    def test_connection_refuses_non_kafka_contract(self):
        api = Fake()
        rc, out = self.run_main(connection, ["c1", "--source-json", self.pg], api)
        self.assertEqual(rc, 2)
        self.assertIn("not kafka", out)

    def test_pipeline_plan_takes_topic_from_contract(self):
        api = Fake()
        rc, out = self.run_main(pipeline, ["--connection", "c1", "--source-json", self.source, "--table", "a.b.c"], api)
        self.assertEqual(rc, 0)
        spec = json.loads(out.split("plan only")[0])
        self.assertEqual(spec["ingestion_definition"]["objects"][0]["table"]["connector_options"]["kafka_options"]
                         ["topics"], ["t1"])
        self.assertEqual(api.made(), [])

    def test_pipeline_topic_flag_wins_over_contract(self):
        api = Fake()
        rc, out = self.run_main(pipeline, ["--connection", "c1", "--topic", "other", "--source-json", self.source,
                                           "--table", "a.b.c"], api)
        spec = json.loads(out.split("plan only")[0])
        self.assertEqual(rc, 0)
        self.assertEqual(spec["ingestion_definition"]["objects"][0]["table"]["connector_options"]["kafka_options"]
                         ["topics"], ["other"])

    def test_pipeline_apply_creates_and_prints_id(self):
        api = Fake()
        rc, out = self.run_main(pipeline, ["--connection", "c1", "--source-json", self.source, "--table", "a.b.c",
                                           "--apply"], api)
        self.assertEqual(rc, 0)
        self.assertIn("pipeline p1\n", out)
        self.assertEqual([c[1] for c in api.made()], ["/api/2.0/pipelines"])


if __name__ == "__main__":
    unittest.main()
