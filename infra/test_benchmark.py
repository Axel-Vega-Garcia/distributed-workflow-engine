"""Offline tests. Never call AWS or write to Kubernetes."""
import json
from unittest import TestCase
from unittest.mock import patch

import benchmark


class ReleaseTests(TestCase):
    def test_render_cloud_only(self):
        manifest = benchmark.render("123456789012", "dwe-bench-check", "123abcd")
        for service in ("coordinator", "worker"):
            self.assertIn(f"123456789012.dkr.ecr.us-east-1.amazonaws.com/dwe-bench-check/{service}:123abcd", manifest)
        for local in ("kind: StatefulSet", "name: postgres", "sslmode=disable", "LoadBalancer", "NodePort"):
            self.assertNotIn(local, manifest)
        self.assertIn("minDomains: 2", manifest)
        self.assertIn("type: Recreate", manifest)
        with self.assertRaises(ValueError):
            benchmark.render("123456789012", "unrelated", "123abcd")

    @patch("benchmark.urlopen")
    @patch("benchmark.run")
    def test_wrong_cluster_aborts_before_writes(self, run, fetch):
        run.side_effect = self.responses("wrong")
        with self.assertRaises(ValueError):
            benchmark.bootstrap()
        fetch.assert_not_called()
        self.assertEqual(run.call_count, 4)

    @patch("benchmark.urlopen")
    @patch("benchmark.run")
    def test_job_failure_removes_temporary_secret(self, run, fetch):
        fetch.return_value.__enter__.return_value.read.return_value = b"fixture CA"

        def respond(*args, payload=None):
            if "get-secret-value" in args:
                return json.dumps({"SecretString": json.dumps({"password": "master-fixture"})})
            if "wait" in args:
                raise TimeoutError("job failed")

        responses = iter(self.responses("expected"))
        run.side_effect = lambda *a, **kw: next(responses, None) or respond(*a, **kw)
        with self.assertRaises(TimeoutError):
            benchmark.bootstrap()
        for call in run.call_args_list:
            self.assertNotIn("master-fixture", str(call.args))
            if "master-fixture" in call.kwargs.get("payload", ""):
                self.assertEqual(json.loads(call.kwargs["payload"])["metadata"]["name"], "database-setup")
        self.assertIn(("delete", "secret", "database-setup", "--ignore-not-found"),
                      [call.args[-4:] for call in run.call_args_list])

    @staticmethod
    def responses(endpoint):
        name = "dwe-bench-check"
        return [
            json.dumps(dict(cluster=name, account="123456789012", vpc="test",
                            host="test.invalid", master_secret_arn="fixture")),
            json.dumps({"Account": "123456789012"}),
            json.dumps({"cluster": {"endpoint": "expected", "tags": {"Environment": name},
                                    "resourcesVpcConfig": {"vpcId": "test"}}}),
            endpoint,
        ]
