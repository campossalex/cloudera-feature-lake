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
    async def lookup(self, key):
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

    def test_batch(self):
        r = self.c.post("/v1/stores/player_feature_store/lookup", json={"keys": ["BOT_001", "NOPE"]})
        self.assertEqual([x["found"] for x in r.json["results"]], [True, False])
        self.assertEqual(self.c.post("/v1/stores/player_feature_store/lookup", json={}).status_code, 400)

    def test_health(self):
        r = self.c.get("/health")
        self.assertEqual((r.status_code, r.json["fluss"]), (200, "connected"))


if __name__ == "__main__":
    unittest.main()
