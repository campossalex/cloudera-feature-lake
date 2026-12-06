"""The registry (SQLite, or PostgreSQL with FL_TEST_DB): import of the seed, column ownership, versions, export."""
import copy
import unittest

from helpers import fresh_db_url, seed

from featurelake import registry


class RegistryTest(unittest.TestCase):
    def setUp(self):
        self.reg = registry.Registry(fresh_db_url())
        self.report = self.reg.import_(seed())

    def test_import(self):
        self.assertEqual(sorted(self.report["sources"]),
                         ["bet_settlements", "bets", "login_events", "player_wallets", "players"])
        store = self.reg.store("player_feature_store")
        self.assertEqual([c["name"] for c in store["columns"]],
                         ["kyc_tier", "balance", "lifetime_deposits", "bets_last_10min",
                          "geo_mismatches_15min", "current_loss_streak", "avg_stake_7d"])
        owners = {c["name"]: c["owner_feature"] for c in store["columns"]}
        self.assertEqual(owners["balance"], "player_dimensions")
        self.assertEqual(owners["avg_stake_7d"], "avg_stake_7d")
        self.assertEqual(self.reg.source("bets")["materialize"]["database"], "betting")
        self.assertIs(self.reg.store("player_feature_store")["tiering"], False)

    def test_reimport_is_idempotent(self):
        before = {f["name"]: f["version"] for f in self.reg.features()}
        report = self.reg.import_(seed())
        self.assertEqual({f["name"]: f["version"] for f in self.reg.features()}, before)
        self.assertEqual(report["added_columns"], {})

    def test_changed_feature_gets_new_version(self):
        f = copy.deepcopy(self.reg.feature("player_feature_store", "bets_last_10min"))
        f["spec"]["window"]["size"] = 5
        saved, added = self.reg.save_feature(f)
        self.assertEqual(saved["version"], 2)
        self.assertEqual(added, [])

    def test_column_owned_by_another_feature(self):
        f = copy.deepcopy(self.reg.feature("player_feature_store", "bets_last_10min"))
        f["name"] = "other"
        with self.assertRaises(registry.Conflict):
            self.reg.save_feature(f, create=True)

    def test_type_cannot_change(self):
        f = copy.deepcopy(self.reg.feature("player_feature_store", "bets_last_10min"))
        f["outputs"][0]["type"] = "INT"
        with self.assertRaises(registry.Conflict):
            self.reg.save_feature(f)

    def test_removed_output_is_deprecated(self):
        f = copy.deepcopy(self.reg.feature("player_feature_store", "player_dimensions"))
        f["outputs"] = f["outputs"][:1]
        del f["spec"]["columns"]["balance"], f["spec"]["columns"]["lifetime_deposits"]
        self.reg.save_feature(f)
        cols = {c["name"]: c for c in self.reg.columns("player_feature_store")}
        self.assertTrue(cols["balance"]["deprecated"])
        self.assertFalse(cols["kyc_tier"]["deprecated"])

    def test_new_feature_adds_column(self):
        f = {"store": "player_feature_store", "name": "bets_last_1h", "mode": "wizard",
             "spec": {"template": "window_agg", "source": "bets", "function": "COUNT",
                      "window": {"size": 1, "unit": "HOUR"}},
             "outputs": [{"name": "bets_last_1h", "type": "BIGINT"}], "last_updated": "event"}
        saved, added = self.reg.save_feature(f, create=True)
        self.assertEqual(added, ["bets_last_1h"])
        self.assertEqual(saved["sources"], ["bets"])
        self.assertEqual(saved["desired_state"], "stopped")

    def test_source_in_use_cannot_be_deleted(self):
        with self.assertRaises(registry.Conflict):
            self.reg.delete_source("bets")

    def test_unknown_source(self):
        f = copy.deepcopy(self.reg.feature("player_feature_store", "bets_last_10min"))
        f["spec"]["source"] = "nope"
        with self.assertRaises(registry.NotFound):
            self.reg.save_feature(f)

    def test_export_roundtrip(self):
        data = self.reg.export()
        other = registry.Registry(fresh_db_url("fl_test_other"))
        other.import_(data)
        self.assertEqual(other.export(), data)

    def test_deployments(self):
        d = self.reg.add_deployment({"job_name": "j", "kind": "feature", "ref": "s.f", "version": 1,
                                     "script": "x", "state": "SUBMITTED", "job_id": "abc"})
        self.reg.update_deployment(d["id"], state="RUNNING", checkpoint="hdfs:///cp/1")
        latest = self.reg.latest_deployment("j")
        self.assertEqual((latest["state"], latest["checkpoint"]), ("RUNNING", "hdfs:///cp/1"))


if __name__ == "__main__":
    unittest.main()
