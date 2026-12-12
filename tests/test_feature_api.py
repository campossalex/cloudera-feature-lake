"""The lookup API against a fake Fluss client: key typing, 404s, batch, column refresh."""
import datetime
import decimal
import importlib.util
import os
import sys
import tempfile
import types
import unittest

from helpers import ROOT, fresh_db_url, seed

ROWS = {"BOT_001": {"player_id": "BOT_001", "bets_last_10min": 23, "balance": decimal.Decimal("10000.00"),
                    "kyc_tier": "BASIC", "avg_stake_7d": None,
                    "last_updated_at": datetime.datetime(2026, 12, 6, 10, 0, 0)}}


class FakeLookuper:
    """Like pyfluss's: locked for the whole of a lookup, which waits for its batch."""
    made = 0

    def __init__(self):
        import asyncio
        self.lock = asyncio.Lock()
        FakeLookuper.made += 1

    async def lookup(self, key):
        import asyncio
        async with self.lock:
            await asyncio.sleep(0.05)
            return ROWS.get(key["player_id"])


class FakeTable:
    def new_lookup(self):
        return types.SimpleNamespace(create_lookuper=lambda: FakeLookuper())


class FakeConn:
    async def get_table(self, path):
        assert (path.database, path.table) == ("betting", "player_feature_store"), path
        return FakeTable()


fake_fluss = types.ModuleType("fluss")
fake_fluss.TablePath = lambda db, t: types.SimpleNamespace(database=db, table=t)
fake_fluss.Config = dict


async def _create(cfg):
    return FakeConn()


fake_fluss.FlussConnection = types.SimpleNamespace(create=_create)


class FeatureApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.modules["fluss"] = fake_fluss
        cls.db = tempfile.NamedTemporaryFile(suffix=".db", delete=False).name
        os.environ["FEATURELAKE_DB"] = (fresh_db_url("fl_test_lookup") if os.environ.get("FL_TEST_DB")
                                        else f"sqlite:///{cls.db}")
        from featurelake.registry import Registry
        Registry().import_(seed())
        spec = importlib.util.spec_from_file_location("feature_api_app", os.path.join(ROOT, "feature_api", "app.py"))
        cls.mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.mod)
        import time
        for _ in range(50):
            if cls.mod._fluss["conn"]:
                break
            time.sleep(0.05)
        cls.c = cls.mod.app.test_client()

    @classmethod
    def tearDownClass(cls):
        os.unlink(cls.db)

    def test_stores(self):
        r = self.c.get("/v1/stores")
        s = r.json["stores"][0]
        self.assertEqual(s["key"], {"name": "player_id", "type": "STRING"})
        self.assertIn("avg_stake_7d", [c["name"] for c in s["columns"]])

    def test_lookup(self):
        r = self.c.get("/v1/stores/player_feature_store/BOT_001")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json["found"])
        self.assertEqual(r.json["features"]["bets_last_10min"], 23)
        self.assertEqual(r.json["features"]["balance"], 10000.0)
        self.assertIsNone(r.json["features"]["avg_stake_7d"])
        self.assertEqual(r.json["last_updated_at"], "2026-12-06T10:00:00")
        self.assertNotIn("player_id", r.json["features"])

    def test_missing_key(self):
        r = self.c.get("/v1/stores/player_feature_store/NOPE")
        self.assertEqual((r.status_code, r.json["found"]), (404, False))

    def test_unknown_store(self):
        self.assertEqual(self.c.get("/v1/stores/nope/x").status_code, 404)

    def test_concurrent_keys_share_a_batch(self):
        # One lookuper would take 40 x 50 ms = 2 s; a pool sends them together.
        import time
        t = time.perf_counter()
        r = self.c.post("/v1/stores/player_feature_store/lookup", json={"keys": ["BOT_001"] * 40})
        self.assertEqual(r.status_code, 200)
        self.assertTrue(all(x["found"] for x in r.get_json()["results"]))
        self.assertLess(time.perf_counter() - t, 0.6)
        made = FakeLookuper.made
        self.c.post("/v1/stores/player_feature_store/lookup", json={"keys": ["BOT_001"] * 40})
        self.assertEqual(FakeLookuper.made, made)              # lookupers are reused

    def test_lookup_batch_timeout_config(self):
        cfg = self.mod.fluss_config(fake_fluss, "f:9123", 1)
        self.assertEqual(cfg, {"bootstrap.servers": "f:9123", "lookup.batch-timeout-ms": "1"})

        def old_config(props):           # pyfluss 1.0.0 rejects keys it does not know
            if "lookup.batch-timeout-ms" in props:
                raise ValueError("Unknown property: lookup.batch-timeout-ms")
            return props
        old = types.SimpleNamespace(Config=old_config)
        self.assertEqual(self.mod.fluss_config(old, "f:9123", 1), {"bootstrap.servers": "f:9123"})

    def test_batch(self):
        r = self.c.post("/v1/stores/player_feature_store/lookup", json={"keys": ["BOT_001", "NOPE"]})
        self.assertEqual([x["found"] for x in r.json["results"]], [True, False])
        self.assertEqual(self.c.post("/v1/stores/player_feature_store/lookup", json={}).status_code, 400)

    def _serving(self, default=None, max_staleness=None):
        """Set avg_stake_7d's default and the store's max staleness, and reload the API's stores."""
        from featurelake.registry import Registry
        reg = Registry()
        f = reg.feature("player_feature_store", "avg_stake_7d")
        v = f["version"]
        for o in f["outputs"]:
            if o["name"] == "avg_stake_7d":
                o["default"] = default
        reg.save_feature(f)
        self.assertEqual(reg.feature("player_feature_store", "avg_stake_7d")["version"], v,
                         "a default is served, not computed: no new job version")
        st = reg.store("player_feature_store")
        reg.save_store({**st, "max_staleness": max_staleness})
        self.mod._stores["at"] = 0

    def test_defaults_and_staleness(self):
        self._serving(default=1.5, max_staleness=60)
        try:
            r = self.c.get("/v1/stores/player_feature_store/BOT_001").json
            self.assertEqual(r["features"]["avg_stake_7d"], 1.5)
            self.assertIn("avg_stake_7d", r["defaulted"])
            self.assertEqual(r["features"]["current_loss_streak"], 0)     # the seed's default
            self.assertTrue(r["stale"])                       # the row is from 2026-12-06
            self.assertEqual(r["features"]["bets_last_10min"], 23)
            # strict: stale values give way to defaults (or null)
            r = self.c.get("/v1/stores/player_feature_store/BOT_001?strict=1").json
            self.assertEqual(r["features"]["bets_last_10min"], 0)            # its default
            self.assertIsNone(r["features"]["kyc_tier"])                      # no default: null
            self.assertEqual(r["features"]["avg_stake_7d"], 1.5)
            # a request's max_staleness overrides the store's
            r = self.c.get("/v1/stores/player_feature_store/BOT_001?max_staleness=infinity").json
            self.assertFalse(r["stale"])
            self.assertEqual(self.c.get("/v1/stores/player_feature_store/BOT_001?max_staleness=soon").status_code, 400)
            # a missing key still 404s, with the defaults
            r = self.c.get("/v1/stores/player_feature_store/NOPE")
            self.assertEqual(r.status_code, 404)
            self.assertEqual(r.json["features"]["avg_stake_7d"], 1.5)
            self.assertIn("avg_stake_7d", r.json["defaulted"])
            r = self.c.post("/v1/stores/player_feature_store/lookup",
                            json={"keys": ["BOT_001"], "max_staleness": "1000d"}).json["results"][0]
            self.assertFalse(r["stale"])
            col = [c for c in self.c.get("/v1/stores/player_feature_store").json["columns"] if c["name"] == "avg_stake_7d"][0]
            self.assertEqual(col["default"], 1.5)
        finally:
            self._serving(default=None, max_staleness=None)
        r = self.c.get("/v1/stores/player_feature_store/BOT_001").json
        self.assertNotIn("stale", r)
        self.assertIsNone(r["features"]["avg_stake_7d"])

    def test_stats_and_checks(self):
        from featurelake.registry import Registry
        reg = Registry()
        f = reg.feature("player_feature_store", "bets_last_10min")
        f["outputs"][0]["expect"] = {"max": 10}
        reg.save_feature(f)
        self.mod._stores["at"] = 0
        try:
            for k in ("BOT_001", "BOT_001", "NOPE"):
                self.c.get(f"/v1/stores/player_feature_store/{k}")
            st = self.c.get("/v1/stores/player_feature_store/stats").json
            self.assertGreaterEqual(st["lookups"], 3)
            self.assertLess(st["found_pct"], 100)
            self.assertGreater(st["age_max"], 0)
            self.assertGreaterEqual(st["checks"]["bets_last_10min"]["broken"], 2)    # 23 > 10
        finally:
            f["outputs"][0].pop("expect")
            reg.save_feature(f)
            self.mod._stores["at"] = 0

    def test_api_key(self):
        self.mod.API_KEY = "s3cret"
        try:
            self.assertEqual(self.c.get("/v1/stores").status_code, 401)
            self.assertEqual(self.c.get("/v1/stores", headers={"X-API-Key": "s3cret"}).status_code, 200)
            self.assertEqual(self.c.get("/health").status_code, 200)
        finally:
            self.mod.API_KEY = ""

    def test_python_client(self):
        import threading
        from werkzeug.serving import make_server
        sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
        from featurelake_client import Client, FeatureLakeError
        srv = make_server("127.0.0.1", 0, self.mod.app, threaded=True)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            fl = Client(f"http://127.0.0.1:{srv.server_port}")
            self.assertIn("player_feature_store", [s["name"] for s in fl.stores()])
            self.assertEqual(fl.get("player_feature_store", "BOT_001")["features"]["bets_last_10min"], 23)
            self.assertFalse(fl.get("player_feature_store", "NOPE")["found"])
            self.assertEqual([r["found"] for r in fl.lookup("player_feature_store", ["BOT_001", "NOPE"])], [True, False])
            self.assertIn("avg_stake_7d", [c["name"] for c in fl.features("player_feature_store")])
            self.assertEqual(fl.get_set("risk_model_v1", "BOT_001")["features"]["bets_last_10min"], 23)
            self.assertEqual([r["key"] for r in fl.lookup_set("risk_model_v1", ["BOT_001", "NOPE"])], ["BOT_001", "NOPE"])
            self.assertEqual([s["name"] for s in fl.sets()], ["risk_model_v1"])
            with self.assertRaises(FeatureLakeError):
                fl.get("nope", "x")
            self.mod.API_KEY = "k"
            try:
                with self.assertRaises(FeatureLakeError) as e:
                    fl.stores()
                self.assertEqual(e.exception.status, 401)
                self.assertTrue(Client(fl.url, api_key="k").stores())
            finally:
                self.mod.API_KEY = ""
        finally:
            srv.shutdown()

    def test_expressions(self):
        from featurelake.registry import Registry
        reg = Registry()
        st = reg.store("player_feature_store")
        exprs = st["expressions"]
        reg.save_store({**st, "expressions": exprs + [
            {"name": "bets_per_unit", "type": "DOUBLE", "expr": "bets_last_10min / stake"},
            {"name": "busy", "type": "BOOLEAN", "expr": "bets_last_10min > 20"}]})
        self.mod._stores["at"] = 0
        try:
            r = self.c.get("/v1/stores/player_feature_store/BOT_001?stake=4").json
            self.assertEqual(r["features"]["bets_per_unit"], 5.75)
            self.assertIs(r["features"]["busy"], True)
            self.assertIsNone(r["features"]["stake_ratio"])                # avg_stake_7d is null
            r = self.c.get("/v1/stores/player_feature_store/BOT_001").json
            self.assertIsNone(r["features"]["bets_per_unit"])              # no stake: null, not an error
            r = self.c.post("/v1/stores/player_feature_store/lookup",
                            json={"keys": ["BOT_001"], "params": {"stake": 23}}).json["results"][0]
            self.assertEqual(r["features"]["bets_per_unit"], 1.0)
            cols = {c["name"]: c for c in self.c.get("/v1/stores/player_feature_store").json["columns"]}
            self.assertEqual(cols["bets_per_unit"]["role"], "expression")
            self.assertEqual(cols["bets_per_unit"]["params"], ["stake"])
        finally:
            reg.save_store({**reg.store("player_feature_store"), "expressions": exprs})
            self.mod._stores["at"] = 0

    def test_feature_sets(self):
        r = self.c.get("/v1/sets").json["sets"]
        self.assertEqual([s["name"] for s in r], ["risk_model_v1"])
        r = self.c.get("/v1/sets/risk_model_v1/BOT_001?stake=10")
        self.assertEqual(r.status_code, 200)
        j = r.json
        self.assertEqual((j["set"], j["version"]), ("risk_model_v1", 1))
        self.assertEqual(list(j["features"]), ["kyc_tier", "bets_last_10min", "geo_mismatches_15min",
                                               "current_loss_streak", "avg_stake_7d", "stake_ratio"])
        self.assertEqual(j["features"]["bets_last_10min"], 23)
        self.assertEqual(j["found"], {"player_feature_store": True})
        self.assertIn("geo_mismatches_15min", j["defaulted"])
        self.assertEqual(self.c.get("/v1/sets/risk_model_v1/NOPE").status_code, 404)
        self.assertEqual(self.c.get("/v1/sets/nope/x").status_code, 404)
        r = self.c.post("/v1/sets/risk_model_v1/lookup", json={"keys": ["BOT_001", "NOPE"]}).json["results"]
        self.assertEqual([x["found"]["player_feature_store"] for x in r], [True, False])
        # strict from the request: stale values give way to defaults
        j = self.c.get("/v1/sets/risk_model_v1/BOT_001?strict=1&max_staleness=60").json
        self.assertEqual(j["features"]["bets_last_10min"], 0)

    def test_health(self):
        r = self.c.get("/health")
        self.assertEqual((r.status_code, r.json["fluss"]), (200, "connected"))


if __name__ == "__main__":
    unittest.main()
