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
                         ["bet_settlements", "bets", "crm_contacts", "login_events", "player_wallets", "players"])
        store = self.reg.store("player_feature_store")
        self.assertEqual([c["name"] for c in store["columns"]],
                         ["kyc_tier", "balance", "lifetime_deposits", "vip_tier", "lifecycle_stage",
                          "self_exclusion_requested", "bets_last_10min", "stake_sum_10min",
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
        f = copy.deepcopy(self.reg.feature("player_feature_store", "geo_mismatches_15min"))
        f["spec"]["window"]["size"] = 5
        saved, added = self.reg.save_feature(f)
        self.assertEqual(saved["version"], 2)
        self.assertEqual(added, [])

    def test_job_group(self):
        self.assertEqual([m["name"] for m in self.reg.group_members("player_feature_store", "bets_10min")],
                         ["bets_last_10min", "stake_sum_10min"])
        f = {"store": "player_feature_store", "name": "max_stake_10min", "mode": "wizard",
             "spec": {"template": "window_agg", "source": "bets", "function": "MAX", "argument": "amount",
                      "window": {"size": 15, "unit": "MINUTE"}, "time": "processing", "job_group": "bets_10min"},
             "outputs": [{"name": "max_stake_10min", "type": "DECIMAL(12,2)"}], "last_updated": "event"}
        from featurelake import sqlgen
        with self.assertRaises(sqlgen.DefinitionError) as e:
            self.reg.save_feature(copy.deepcopy(f), create=True)
        self.assertIn("window", str(e.exception))
        f["spec"].update(window={"size": 10, "unit": "MINUTE"},
                         reset={"enabled": True, "value": "NULL", "slide": {"size": 10, "unit": "SECOND"}, "size": {"size": 20, "unit": "MINUTE"}})
        self.reg.save_feature(f, create=True)
        self.assertEqual(len(self.reg.group_members("player_feature_store", "bets_10min")), 3)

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

    def test_tags_owner_and_defaults(self):
        f = copy.deepcopy(self.reg.feature("player_feature_store", "bets_last_10min"))
        v = f["version"]
        f["tags"] = "Fraud, #velocity fraud"
        f["owner"] = " risk-team "
        f["outputs"][0]["default"] = "0"
        f["outputs"][0]["expect"] = {"min": 0}
        saved, _ = self.reg.save_feature(f)
        self.assertEqual((saved["tags"], saved["owner"], saved["version"]), (["fraud", "velocity"], "risk-team", v))
        col = {c["name"]: c for c in self.reg.columns("player_feature_store")}["bets_last_10min"]
        self.assertEqual(col["default_value"], 0)
        with self.assertRaises(registry.sqlgen.DefinitionError):
            self.reg.save_feature({**f, "tags": ["Not OK!"]})
        f["outputs"][0]["default"] = "many"
        with self.assertRaises(registry.sqlgen.DefinitionError):
            self.reg.save_feature(f)
        st = self.reg.store("player_feature_store")
        self.assertEqual(self.reg.save_store({**st, "max_staleness": "120", "owner": "risk"})["max_staleness"], 120)
        with self.assertRaises(registry.sqlgen.DefinitionError):
            self.reg.save_store({**st, "max_staleness": -1})
        src = self.reg.source("bets")
        self.assertEqual(self.reg.save_source({**src, "tags": ["betting"], "owner": "data"})["tags"], ["betting"])
        exported = self.reg.export()
        self.assertEqual([x for x in exported["features"] if x["name"] == "bets_last_10min"][0]["tags"], ["fraud", "velocity"])

    def test_versions_history(self):
        versions = self.reg.feature_versions("player_feature_store", "bets_last_10min")
        self.assertEqual([v["version"] for v in versions], [1])
        f = copy.deepcopy(self.reg.feature("player_feature_store", "bets_last_10min"))
        f["spec"].pop("job_group")                       # leaves its group: may change its window
        f["spec"]["window"]["size"] = 5
        self.reg.save_feature(f)
        f["description"] = "only the description"       # metadata: no new version
        self.reg.save_feature(f)
        versions = self.reg.feature_versions("player_feature_store", "bets_last_10min")
        self.assertEqual([v["version"] for v in versions], [2, 1])
        self.assertEqual(versions[1]["definition"]["spec"]["window"]["size"], 10)
        self.assertEqual(versions[0]["definition"]["description"], "only the description")
        self.reg.delete_feature("player_feature_store", "bets_last_10min")
        self.assertEqual(self.reg.execute("SELECT COUNT(*) AS n FROM feature_versions WHERE name = %s",
                                          ["bets_last_10min"])[0]["n"], 0)

    def test_migrates_an_old_registry(self):
        import sqlite3, tempfile, os
        path = tempfile.NamedTemporaryFile(suffix=".db", delete=False).name
        try:
            con = sqlite3.connect(path)
            con.execute("CREATE TABLE stores (name TEXT PRIMARY KEY, database TEXT NOT NULL, key_column TEXT NOT NULL, "
                        "key_type TEXT NOT NULL, buckets INTEGER NOT NULL, tiering INTEGER NOT NULL, freshness TEXT, "
                        "description TEXT, created_at TEXT, updated_at TEXT)")
            con.execute("INSERT INTO stores (name, database, key_column, key_type, buckets, tiering) "
                        "VALUES ('old', 'db', 'id', 'STRING', 4, 0)")
            con.commit(); con.close()
            reg = registry.Registry(f"sqlite:///{path}")
            self.assertIsNone(reg.store("old")["max_staleness"])
            self.assertEqual(reg.save_store({**reg.store("old"), "max_staleness": 30})["max_staleness"], 30)
        finally:
            os.unlink(path)

    def test_alerts(self):
        for i in range(3):
            self.reg.add_alert({"level": "error", "job_name": f"fl-x-{i}", "state": "FAILED", "message": f"m{i}"})
        a = self.reg.alerts(2)
        self.assertEqual([x["message"] for x in a], ["m2", "m1"])
        self.assertIs(a[0]["sent"], False)

    def test_deployments(self):
        d = self.reg.add_deployment({"job_name": "j", "kind": "feature", "ref": "s.f", "version": 1,
                                     "script": "x", "state": "SUBMITTED", "job_id": "abc"})
        self.reg.update_deployment(d["id"], state="RUNNING", checkpoint="hdfs:///cp/1")
        latest = self.reg.latest_deployment("j")
        self.assertEqual((latest["state"], latest["checkpoint"]), ("RUNNING", "hdfs:///cp/1"))


if __name__ == "__main__":
    unittest.main()
