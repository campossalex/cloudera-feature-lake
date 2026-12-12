"""The offline store: history tables and jobs, daily profiles, on-demand expressions, and
feature sets in the registry. No cluster needed."""
import datetime
import os
import sys
import unittest

from helpers import ROOT, seed

sys.path.insert(0, os.path.join(ROOT, "sql-editor"))

from featurelake import expr, offline, sqlgen  # noqa: E402
from featurelake.registry import Conflict, Registry  # noqa: E402

ENV = {"fluss_bootstrap": "fluss:9123"}


def flat(sql):
    return " ".join(sql.split())


class ExprTest(unittest.TestCase):
    def ev(self, text, **env):
        return expr.evaluate(expr.parse(text), env)

    def test_evaluates_like_sql(self):
        self.assertEqual(self.ev("stake / nullif(avg, 0)", stake=120, avg=40), 3.0)
        self.assertIsNone(self.ev("stake / nullif(avg, 0)", stake=120, avg=0))
        self.assertIsNone(self.ev("stake / avg", stake=1, avg=0))            # division by zero: null
        self.assertIsNone(self.ev("a + 1", a=None))                          # null in, null out
        self.assertEqual(self.ev("coalesce(a, b, 3)", a=None, b=None), 3)
        self.assertEqual(self.ev("'high' if a > 5 else 'normal'", a=6), "high")
        self.assertEqual(self.ev("'high' if a > 5 else 'normal'", a=None), "normal")
        self.assertTrue(self.ev("a > 1 and b == 'X'", a=2, b="X"))
        self.assertFalse(self.ev("a > 1 and b", a=0, b=None))               # false and null: false
        self.assertIsNone(self.ev("a > 1 and b", a=2, b=None))
        self.assertEqual(self.ev("greatest(a, b)", a=1, b=4), 4)
        self.assertEqual(self.ev("round(a, 1)", a=1.26), 1.3)
        self.assertEqual(self.ev("x * 2", x="21"), 42)                      # a request parameter, as text

    def test_rejects(self):
        for bad in ("__import__('os')", "a.b", "a[0]", "open('x')", "lambda: 1", "a < b < c", "", "f(x=1)",
                    "[1, 2]", "a if b"):
            with self.subTest(bad=bad), self.assertRaises(expr.ExprError):
                expr.parse(bad)

    def test_names(self):
        t = expr.parse("'high' if stake / nullif(avg, 0) > 5 and not flag else coalesce(tier, 'none')")
        self.assertEqual(expr.names(t), ["stake", "avg", "flag", "tier"])

    def test_check_expressions(self):
        ok = expr.check_expressions([{"name": "r", "type": "double", "expr": "a / b"}], ["a"], "k")
        self.assertEqual(ok, [{"name": "r", "type": "DOUBLE", "expr": "a / b"}])
        for bad in ([{"name": "a", "expr": "1"}], [{"name": "r", "type": "DATE", "expr": "1"}],
                    [{"name": "r", "expr": "r + 1"}], [{"name": "k", "expr": "1"}], [{"name": "1x", "expr": "1"}]):
            with self.subTest(bad=bad), self.assertRaises(expr.ExprError):
                expr.check_expressions(bad, ["a"], "k")


class OfflineSqlTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.reg = Registry("sqlite:///:memory:")
        cls.reg.import_(seed())
        cls.st = cls.reg.store("player_feature_store")

    def test_history_table_and_job(self):
        ddl = flat(offline.history_ddl(self.st, self.st["columns"]))
        self.assertIn("CREATE TABLE IF NOT EXISTS fluss.betting.player_feature_store__history ( player_id STRING,", ddl)
        self.assertIn("last_updated_at TIMESTAMP(3), change_type STRING, log_offset BIGINT, logged_at TIMESTAMP(3) )", ddl)
        self.assertIn("'bucket.key' = 'player_id'", ddl)
        self.assertIn("'table.datalake.enabled' = 'true'", ddl)             # the lake, whether or not the store tiers
        self.assertNotIn("datalake", offline.history_ddl(self.st, self.st["columns"], lake=False))
        job = flat(offline.history_script(self.st, self.st["columns"], ENV))
        # Target columns by name: a column added later sits after logged_at in the table.
        self.assertIn("INSERT INTO fluss.betting.player_feature_store__history (player_id, kyc_tier,", job)
        self.assertIn("last_updated_at, change_type, log_offset, logged_at) SELECT", job)
        self.assertIn("SET 'pipeline.name' = 'fl-history-player_feature_store';", job)
        self.assertIn("FROM fluss.betting.`player_feature_store$changelog` /*+ OPTIONS('scan.startup.mode' = 'earliest') */ "
                      "WHERE _change_type <> 'update_before';", job)
        self.assertIn("avg_stake_7d, last_updated_at, _change_type, _log_offset, CAST(_commit_timestamp AS TIMESTAMP(3))", job)
        later = offline.history_script(self.st, self.st["columns"], ENV, start_ms=1765000000000)
        self.assertIn("'scan.startup.mode' = 'timestamp', 'scan.startup.timestamp' = '1765000000000'", later)
        self.assertEqual(flat(offline.history_add_column_ddl(self.st, {"name": "x", "type": "INT"})),
                         "ALTER TABLE fluss.betting.player_feature_store__history ADD x INT;")

    def test_profile(self):
        cols = [c for c in self.st["columns"] if c["name"] in ("bets_last_10min", "kyc_tier")]
        sql = flat(offline.profile_select(self.st, cols, datetime.date(2026, 12, 1)))
        self.assertIn("AVG(CAST(`bets_last_10min` AS DOUBLE)) AS `bets_last_10min__mean`", sql)
        self.assertIn("COUNT(`kyc_tier`) AS `kyc_tier__n`", sql)
        self.assertNotIn("kyc_tier__mean", sql)                              # not a number
        self.assertIn("WHERE CAST(logged_at AS DATE) >= DATE '2026-12-01'", sql)
        self.assertIn("ROW_NUMBER() OVER (PARTITION BY `player_id`, log_offset ORDER BY logged_at) AS rn", sql)


class RegistryTest(unittest.TestCase):
    def setUp(self):
        self.reg = Registry("sqlite:///:memory:")
        self.reg.import_(seed())

    def test_seed(self):
        st = self.reg.store("player_feature_store")
        self.assertTrue(st["history"])
        self.assertEqual(st["profile_days"], 14)
        self.assertEqual([e["name"] for e in st["expressions"]], ["stake_ratio"])
        fs = self.reg.feature_set("risk_model_v1")
        self.assertEqual(fs["version"], 1)
        self.assertIn("player_feature_store.stake_ratio", fs["features"])

    def test_history_default_and_kept(self):
        self.reg.save_store({"name": "s2", "database": "db", "key_column": "k", "tiering": True})
        self.assertTrue(self.reg.store("s2")["history"])                    # tiered: on by default
        self.reg.save_store({"name": "s3", "database": "db", "key_column": "k"})
        self.assertFalse(self.reg.store("s3")["history"])
        self.reg.save_store({"name": "s3", "database": "db", "key_column": "k", "history": True})
        self.reg.save_store({"name": "s3", "database": "db", "key_column": "k", "description": "x"})
        self.assertTrue(self.reg.store("s3")["history"])                    # not sent: kept
        with self.assertRaises(sqlgen.DefinitionError):
            self.reg.save_store({"name": "s3", "database": "db", "key_column": "k", "profile_days": 400})

    def test_expression_names(self):
        with self.assertRaises(sqlgen.DefinitionError):
            self.reg.save_store({**self.reg.store("player_feature_store"),
                                 "expressions": [{"name": "kyc_tier", "expr": "1"}]})
        with self.assertRaises(Conflict):                                    # a feature cannot take its name
            self.reg.add_column("player_feature_store", {"name": "stake_ratio", "type": "DOUBLE"}, "x")
        with self.assertRaises(Conflict):
            self.reg.add_column("player_feature_store", {"name": "logged_at", "type": "INT"}, "x")

    def test_feature_set_versions(self):
        fs = self.reg.feature_set("risk_model_v1")
        same = self.reg.save_feature_set({**fs, "description": "edited"})
        self.assertEqual(same["version"], 1)                                # metadata: same version
        v2 = self.reg.save_feature_set({**fs, "features": fs["features"][:2]})
        self.assertEqual(v2["version"], 2)
        self.assertEqual([v["version"] for v in self.reg.feature_set_versions("risk_model_v1")], [2, 1])
        for bad in ([], ["player_feature_store"], ["player_feature_store.nope"], ["nope.x"]):
            with self.subTest(bad=bad), self.assertRaises((sqlgen.DefinitionError, KeyError)):
                self.reg.save_feature_set({"name": "x", "features": bad})

    def test_export_round_trip(self):
        data = self.reg.export()
        self.assertEqual([f["name"] for f in data["feature_sets"]], ["risk_model_v1"])
        other = Registry("sqlite:///:memory:")
        other.import_(data)
        self.assertEqual(other.feature_set("risk_model_v1")["features"], self.reg.feature_set("risk_model_v1")["features"])
        self.assertEqual(other.store("player_feature_store")["expressions"], self.reg.store("player_feature_store")["expressions"])

    def test_simple_mode_drops_what_needs_history(self):
        from featurelake.api import simple_mode
        data = simple_mode(seed())
        st = data["stores"][0]
        self.assertEqual(st["expressions"], [])                              # reads avg_stake_7d, a history feature
        fs = data["feature_sets"][0]["features"]
        self.assertNotIn("player_feature_store.avg_stake_7d", fs)
        self.assertNotIn("player_feature_store.stake_ratio", fs)
        Registry("sqlite:///:memory:").import_(data)                         # and it imports


if __name__ == "__main__":
    unittest.main()
