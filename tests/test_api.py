"""The /api/fl/ endpoints, through Flask's test client, on a SQLite registry and with no
cluster: everything that does not need Flink (import, graphs, the wizard's draft graph
and SQL, the job list) must work; what needs Flink must fail cleanly."""
import os
import tempfile
import unittest

from helpers import fresh_db_url, seed

from flask import Flask

from featurelake import api


class ApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        os.environ["FEATURELAKE_DB"] = (fresh_db_url("fl_test_api") if os.environ.get("FL_TEST_DB")
                                        else f"sqlite:///{cls.tmp.name}/fl.db")
        os.environ["GATEWAY_URL"] = os.environ["FLINK_URL"] = "http://127.0.0.1:1"
        os.environ["KAFKA_BOOTSTRAP"] = "127.0.0.1:1"
        api._state.clear()
        app = Flask(__name__)
        app.register_blueprint(api.bp)
        cls.c = app.test_client()
        r = cls.c.post("/api/fl/import", json={"data": seed()})
        assert r.status_code == 200, r.get_json()

    @classmethod
    def tearDownClass(cls):
        api._state.clear()
        cls.tmp.cleanup()

    def test_jobs_and_databases(self):
        j = self.c.get("/api/fl/jobs").get_json()
        names = [x["name"] for x in j["jobs"]]
        self.assertIn("fl-ingest-bets", names)
        self.assertIn("fl-player_feature_store-g-bets_10min", names)      # bets_last_10min + stake_sum_10min
        self.assertIn("fl-history-player_feature_store", names)
        self.assertEqual(len(names), 11)           # 4 ingest jobs (one an HTTP API) + 7 features in 6 jobs + 1 history
        self.assertIn("fl-ingest-crm_contacts", names)
        kinds = {x["name"]: (x["kind"], x["ref"]) for x in j["jobs"]}
        self.assertEqual(kinds["fl-player_feature_store-g-bets_10min"], ("group", "player_feature_store.bets_10min"))
        f = self.c.get("/api/fl/stores/player_feature_store/features/stake_sum_10min").get_json()
        self.assertEqual(f["job_group"], "bets_10min")
        self.assertEqual([m["name"] for m in f["group_members"]], ["bets_last_10min"])
        # The shared job's script with the members that run (none yet) plus this one.
        self.assertIn("'pipeline.name' = 'fl-player_feature_store-g-bets_10min'", f["script"])
        self.assertIn("CAST(SUM(amount) OVER w AS DECIMAL(14,2))", f["script"])
        self.assertEqual(j["databases"], ["betting"])
        self.assertTrue(all(x["state"] == "NOT_DEPLOYED" for x in j["jobs"]))

    def test_feature_sets(self):
        r = self.c.post("/api/fl/sets", json={"name": "s1", "features": ["player_feature_store.kyc_tier"]})
        self.assertEqual(r.status_code, 201, r.get_json())
        r = self.c.put("/api/fl/sets/s1", json={"features": ["player_feature_store.kyc_tier", "player_feature_store.stake_ratio"]})
        self.assertEqual(r.get_json()["version"], 2)
        self.assertEqual([v["version"] for v in self.c.get("/api/fl/sets/s1").get_json()["versions"]], [2, 1])
        self.assertEqual(self.c.delete("/api/fl/sets/s1").status_code, 200)

    def test_profile_days(self):
        base = "/api/fl/stores/player_feature_store/features/bets_last_10min/profile"
        self.assertEqual(self.c.get(base + "?days=0").status_code, 400)
        self.assertEqual(self.c.get(base + "?days=400").status_code, 400)
        self.assertEqual(self.c.get(base + "?days=x").status_code, 400)
        self.assertIn(self.c.get(base + "?days=30").status_code, (422, 502))   # needs Flink

    def test_feature_graph_focuses(self):
        g = self.c.get("/api/fl/graph/feature/player_feature_store/bets_last_10min").get_json()
        ids = {n["id"] for n in g["nodes"]}
        self.assertTrue({"src:bets", "ingest:bets", "table:bets", "lake:bets", "job:player_feature_store.bets_last_10min",
                         "store:player_feature_store", "api:player_feature_store", "others:player_feature_store"} <= ids)
        into_store = [e for e in g["edges"] if e["to"] == "store:player_feature_store" and e.get("columns")]
        self.assertEqual(into_store[0]["columns"], ["bets_last_10min"])

    def test_draft_graph_adds_the_unsaved_feature(self):
        draft = {"name": "stake_sum_1h", "mode": "wizard",
                 "spec": {"template": "window_agg", "source": "login_events", "function": "COUNT", "argument": "*",
                          "window": {"size": 1, "unit": "HOUR"}},
                 "outputs": [{"name": "logins_1h", "type": "BIGINT", "role": "feature"}]}
        g = self.c.post("/api/fl/graph/draft/player_feature_store", json=draft).get_json()
        job = next(n for n in g["nodes"] if n["id"] == "job:player_feature_store.stake_sum_1h")
        self.assertTrue(job["focus"])
        store = next(n for n in g["nodes"] if n["type"] == "store")
        self.assertIn("logins_1h", [c["name"] for c in store["columns"]])
        self.assertIn("src:login_events", {n["id"] for n in g["nodes"]})
        # Nothing saved.
        self.assertEqual(self.c.get("/api/fl/stores/player_feature_store/features/stake_sum_1h").status_code, 404)

    def test_draft_sql_and_errors(self):
        r = self.c.post("/api/fl/stores/player_feature_store/sql",
                        json={"name": "x", "mode": "sql", "sql": "SELECT player_id, 1 AS y, event_ts FROM bets_live",
                              "sources": ["bets"], "outputs": [{"name": "y", "type": "INT"}]})
        self.assertEqual(r.status_code, 200)
        self.assertIn("INSERT INTO fluss.betting.player_feature_store", r.get_json()["script"])
        r = self.c.post("/api/fl/stores/player_feature_store/sql", json={"name": "x", "mode": "sql", "sql": ""})
        self.assertEqual(r.status_code, 400)

    def test_deploy_without_cluster_fails_cleanly(self):
        r = self.c.post("/api/fl/stores/player_feature_store/features/bets_last_10min/deploy", json={})
        self.assertEqual(r.status_code, 502)
        self.assertIn("error", r.get_json())

    def test_status_reports_flink_unreachable(self):
        st = self.c.get("/api/fl/graph/store/player_feature_store/status").get_json()
        self.assertTrue(st["flink_error"])
        self.assertTrue(all(j["state"] == "NOT_DEPLOYED" for j in st["jobs"].values()))


if __name__ == "__main__":
    unittest.main()
