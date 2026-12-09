"""Job alerts: one per change of state, a restart count that grows, and recovery."""
import unittest
from unittest import mock

from helpers import fresh_db_url

from featurelake import engine as eng, registry


class AlertTest(unittest.TestCase):
    def setUp(self):
        self.reg = registry.Registry(fresh_db_url())
        self.e = eng.Engine.__new__(eng.Engine)       # no Flink, no gateway: only the alert logic
        self.e.reg, self.e.alerted, self.e.restarts, self.e.last_error = self.reg, {}, {}, None
        self.dep = {"job_id": "j1", "ref": "s.f", "kind": "feature", "error": "boom"}

    def msgs(self):
        return [a["message"] for a in reversed(self.reg.alerts())]

    def test_transitions(self):
        e = self.e
        e.check_alert("fl-s-f", self.dep, "RUNNING", 0)        # first sight: baseline only
        e.check_alert("fl-s-f", self.dep, "RUNNING", 0)
        e.check_alert("fl-s-f", self.dep, "RUNNING", 2)        # two restarts
        e.check_alert("fl-s-f", self.dep, "FAILED")
        e.check_alert("fl-s-f", self.dep, "FAILED")            # no repeat
        e.check_alert("fl-s-f", self.dep, "RUNNING", 2)        # recovered
        self.assertEqual(self.msgs(), ["fl-s-f restarted 2 times (2 since it was deployed)",
                                       "fl-s-f failed: boom", "fl-s-f is running again (was failed)"])
        self.assertEqual([a["level"] for a in reversed(self.reg.alerts())], ["warn", "error", "info"])

    def test_cancelled_outside_the_app(self):
        self.e.check_alert("fl-s-f", self.dep, "CANCELED")
        self.assertEqual(self.msgs(), ["fl-s-f was cancelled outside the app (Flink UI or REST)"])

    def test_webhook(self):
        with mock.patch.dict("os.environ", {"ALERT_WEBHOOK_URL": "http://hook.example/x"}), \
                mock.patch.object(eng.requests, "post") as post:
            self.e.check_alert("fl-s-f", self.dep, "LOST")
        body = post.call_args.kwargs["json"]
        self.assertIn("fl-s-f is not running in Flink any more", body["text"])
        self.assertTrue(self.reg.alerts()[0]["sent"])


if __name__ == "__main__":
    unittest.main()
