"""The Load generator: live per-topic rates in the event generator (datagen/live_rates.py)
and its own UI and API on LOADGEN_PORT."""
import json
import os
import socket
import sys
import time
import unittest
import urllib.error
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "datagen"))
import live_rates  # noqa: E402
from live_rates import Bucket, LiveRates, Meter  # noqa: E402


class LiveRatesTest(unittest.TestCase):
    def test_set_validates_and_zero_means_demo(self):
        r = LiveRates(max_per_key=1000, max_total=1500)
        self.assertEqual(r.current(), {"bets": None, "settlements": None, "logins": None})
        r.set({"bets": 500, "logins": "20"})
        self.assertEqual(r.current(), {"bets": 500.0, "settlements": None, "logins": 20.0})
        r.set({"logins": 0})
        self.assertIsNone(r.current()["logins"])
        for bad, msg in [({"orders": 1}, "unknown"), ({"bets": -1}, "0 or more"), ({"bets": "x"}, "number"),
                         ({"bets": 1001}, "per topic"), ({"bets": 900, "settlements": 700}, "in total")]:
            with self.assertRaisesRegex(ValueError, msg):
                r.set(bad)
        self.assertEqual(r.current()["bets"], 500.0)          # a refused change changes nothing
        r.set(None, reset=True)
        self.assertEqual(set(r.current().values()), {None})

    def test_reset_after_returns_to_demo(self):
        r = LiveRates()
        r.set({"bets": 100}, reset_after_s=0.05)
        self.assertIsNotNone(r.reset_at)
        time.sleep(0.08)
        self.assertIsNone(r.current()["bets"])
        self.assertIsNone(r.reset_at)
        r.set({"bets": 100}, reset_after_s=0)                  # 0: no automatic reset
        self.assertIsNone(r.reset_at)

    def test_bucket_paces_without_bursts(self):
        b = Bucket()
        sent = sum(b.take(0.001, 2500) for _ in range(1000))   # 1 s in 1 ms steps
        self.assertAlmostEqual(sent, 2500, delta=2)
        b = Bucket()
        self.assertEqual(b.take(60, 100), 100)                 # a 60 s stall sends 1 s worth, not 6000
        self.assertGreater(Bucket().wait(1000), 0)

    def test_meter_averages_whole_seconds(self):
        m, t0 = Meter(window=5), 1000.0
        for s in range(10):
            m.add("bets", 200, t0 + s)
        self.assertEqual(m.rates(t0 + 10.5)["bets"], 200.0)
        self.assertEqual(m.rates(t0 + 30)["bets"], 0.0)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LoadGeneratorServerTest(unittest.TestCase):
    """The Load generator's own server (baseline_generator.py runs it on LOADGEN_PORT)."""

    @classmethod
    def setUpClass(cls):
        cls.rates = LiveRates(max_per_key=5000, max_total=8000)
        cls.meter = Meter()
        port = free_port()
        cls.srv = live_rates.serve(port, cls.rates, cls.meter, lambda: {
            "topics": {"bets": "bets", "settlements": "bet_settlements", "logins": "login_events"},
            "demo": {"bets": 2.2, "settlements": 2.2, "logins": 0.04}, "players": 1000,
            "pending_settlements": 0, "workers": 4,
            "sources": {"bets": {"source": "bets", "format": "json", "used_by": ["player_feature_store.bets_last_10min"]}}},
            host="127.0.0.1")
        cls.url = f"http://127.0.0.1:{port}"

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()

    def setUp(self):
        self.rates.set(None, reset=True)

    def call(self, method, path, body=None):
        req = urllib.request.Request(self.url + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, r.headers.get("Content-Type"), r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.headers.get("Content-Type"), e.read()

    def test_serves_the_ui(self):
        code, ctype, body = self.call("GET", "/")
        self.assertEqual(code, 200)
        self.assertIn("text/html", ctype)
        self.assertIn(b"Load generator", body)
        self.assertEqual(self.call("GET", "/nothing")[0], 404)

    def test_state(self):
        code, _, body = self.call("GET", "/rates")
        r = json.loads(body)
        self.assertEqual(code, 200)
        self.assertEqual(r["targets"], {"bets": None, "settlements": None, "logins": None})
        self.assertEqual(r["topics"]["settlements"], "bet_settlements")
        self.assertEqual(r["sources"]["bets"]["used_by"], ["player_feature_store.bets_last_10min"])
        self.assertEqual((r["max_per_topic"], r["workers"]), (5000, 4))

    def test_set_and_reset(self):
        code, _, body = self.call("PUT", "/rates", {"rates": {"bets": 1200, "logins": 50}, "reset_after_min": 10})
        r = json.loads(body)
        self.assertEqual(code, 200)
        self.assertEqual(r["targets"], {"bets": 1200.0, "settlements": None, "logins": 50.0})
        self.assertAlmostEqual(r["reset_at"] - time.time(), 600, delta=5)
        self.call("PUT", "/rates", {"rates": {"bets": None}})
        self.assertEqual(self.rates.current(), {"bets": None, "settlements": None, "logins": 50.0})
        self.call("PUT", "/rates", {"reset": True})
        self.assertEqual(set(self.rates.current().values()), {None})
        self.assertIsNone(self.rates.reset_at)

    def test_refuses_bad_rates(self):
        for rates, msg in [({"orders": 1}, "unknown"), ({"bets": 6000}, "per topic"),
                           ({"bets": 5000, "logins": 4000}, "in total"), ({"bets": -3}, "0 or more")]:
            code, _, body = self.call("PUT", "/rates", {"rates": rates})
            self.assertEqual(code, 400, rates)
            self.assertIn(msg, json.loads(body)["error"])
        self.assertEqual(set(self.rates.current().values()), {None})


if __name__ == "__main__":
    unittest.main()
