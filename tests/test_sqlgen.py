"""SQL generation: golden files for every generated script, plus equivalence with the
hand-written jobs the seed replaces (flink_sql/05 and 08).

    python3 -m unittest discover -s tests            # from the repo root
    UPDATE_GOLDEN=1 python3 -m unittest discover -s tests   # rewrite tests/golden/
"""
import copy
import os
import re
import unittest

from helpers import ENV, ROOT, norm, seed

from featurelake import sqlgen
from featurelake.gateway import split_statements

GOLDEN = os.path.join(ROOT, "tests", "golden")


def inserts(script):
    """The INSERT statements of a script, STATEMENT SETs opened up."""
    out = []
    for stmt in split_statements(script):
        m = re.match(r"\s*EXECUTE\s+STATEMENT\s+SET\s+BEGIN(.*)END\s*$", stmt, re.S | re.I)
        if m:
            out += [s for s in split_statements(m.group(1))]
        elif re.match(r"\s*INSERT\b", stmt, re.I):
            out.append(stmt)
    return out


def original_job(rel, pipeline):
    with open(os.path.join(ROOT, "flink_sql", rel)) as f:
        text = f.read()
    stmts = split_statements(text)
    i = next(i for i, s in enumerate(stmts) if f"'{pipeline}'" in s)
    return inserts(stmts[i + 1] + ";")


class Golden(unittest.TestCase):
    """Every script the seed generates, byte for byte."""

    def setUp(self):
        self.d = seed()
        self.sources = {s["name"]: s for s in self.d["sources"]}
        self.store = self.d["stores"][0]

    def check(self, name, text):
        path = os.path.join(GOLDEN, name)
        if os.environ.get("UPDATE_GOLDEN") or not os.path.exists(path):
            os.makedirs(GOLDEN, exist_ok=True)
            with open(path, "w") as f:
                f.write(text)
        with open(path) as f:
            self.assertEqual(f.read(), text, f"{name} changed: rerun with UPDATE_GOLDEN=1 if intended")

    def test_features(self):
        groups = {}
        for f in self.d["features"]:
            if sqlgen.job_group(f):
                groups.setdefault(sqlgen.job_group(f), []).append(f)
                continue
            self.check(f"feature_{f['name']}.sql", sqlgen.feature_script(self.store, f, self.sources, ENV))
        self.assertEqual(sorted(groups), ["bets_10min"])
        for g, members in groups.items():
            self.check(f"group_{g}.sql", sqlgen.group_script(self.store, g, members, self.sources, ENV))

    def test_ingest(self):
        for s in self.d["sources"]:
            if sqlgen.is_materialized(s):
                self.check(f"ingest_{s['name']}.sql", sqlgen.ingest_script(s, ENV) + "\n" + sqlgen.materialized_ddl(s))

    def test_store(self):
        cols = [{"name": o["name"], "type": o["type"]} for f in self.d["features"] for o in f["outputs"]]
        self.check("store_player_feature_store.sql", sqlgen.store_ddl(self.store, cols))


class Equivalence(unittest.TestCase):
    """The seed's features generate the same INSERTs as the hand-written jobs."""

    def setUp(self):
        d = seed()
        self.sources = {s["name"]: s for s in d["sources"]}
        self.store = d["stores"][0]
        self.features = {f["name"]: f for f in d["features"]}

    def same(self, feature, rel, pipeline, swap=()):
        got = inserts(sqlgen.feature_script(self.store, self.features[feature], self.sources, ENV))
        want = original_job(rel, pipeline)
        self.assertEqual(len(got), len(want))
        for g, w in zip(got, want):
            g = norm(g)
            for a, b in swap:
                g = g.replace(a, b)
            self.assertEqual(g, norm(w))

    def test_bet_velocity(self):
        self.same("bets_last_10min", "05_feature_calculations.sql", "jobB1-bet-velocity")

    def test_geo_mismatches(self):
        self.same("geo_mismatches_15min", "05_feature_calculations.sql", "jobD-geo-mismatches")

    def test_loss_streak(self):
        self.same("current_loss_streak", "05_feature_calculations.sql", "jobC2-loss-streak")

    def test_avg_stake(self):
        # 08 reads the table directly; the app reads it through the bets_history view.
        self.same("avg_stake_7d", "08_add_feature_avg_stake.sql", "jobE-avg-stake-7d",
                  swap=[("bets_history", "fluss.betting.bets")])


class Generation(unittest.TestCase):
    def setUp(self):
        d = seed()
        self.sources = {s["name"]: s for s in d["sources"]}
        self.store = d["stores"][0]
        self.features = {f["name"]: f for f in d["features"]}
        # The single-feature tests use bets_last_10min on its own, out of its job group.
        self.members = [copy.deepcopy(f) for f in d["features"] if sqlgen.job_group(f) == "bets_10min"]
        self.features["bets_last_10min"]["spec"].pop("job_group")

    # ── job groups ──
    def test_group_is_one_job(self):
        script = sqlgen.group_script(self.store, "bets_10min", self.members, self.sources, ENV)
        stmts = inserts(script)
        self.assertEqual(len(stmts), 2)                        # the OVER window + the reset
        self.assertIn("INSERT INTO fluss.betting.player_feature_store (player_id, bets_last_10min, stake_sum_10min, last_updated_at)", stmts[0])
        self.assertIn("CAST(COUNT(*) OVER w AS BIGINT)", stmts[0])
        self.assertIn("CAST(SUM(amount) OVER w AS DECIMAL(14,2))", stmts[0])
        self.assertEqual(stmts[0].count("WINDOW w AS"), 1)
        self.assertIn("SELECT player_id, CAST(0 AS BIGINT), CAST(0 AS DECIMAL(14,2)), window_end", stmts[1])
        self.assertEqual(script.count("CREATE TEMPORARY VIEW bets_live"), 1)
        self.assertEqual(script.count("'pipeline.name'"), 1)
        self.assertIn("'pipeline.name' = 'fl-player_feature_store-g-bets_10min'", script)
        self.assertEqual(sqlgen.job_name(self.members[0]), "fl-player_feature_store-g-bets_10min")

    def test_group_of_one_is_the_feature(self):
        solo = self.features["bets_last_10min"]
        one = sqlgen.group_script(self.store, "g", [solo], self.sources, ENV)
        self.assertEqual(inserts(one), inserts(sqlgen.feature_script(self.store, solo, self.sources, ENV)))

    def test_group_members_must_share_the_window(self):
        a, b = self.members
        for change, field in ((lambda f: f["spec"]["window"].update(size=15), "window"),
                              (lambda f: f["spec"].update(source="login_events"), "source"),
                              (lambda f: f["spec"].update(filter="amount > 10"), "filter"),
                              (lambda f: f["spec"].update(time="event"), "time"),
                              (lambda f: f["spec"].update(runtime={"parallelism": 2}), "runtime"),
                              (lambda f: f.update(last_updated="processing"), "last_updated")):
            other = copy.deepcopy(b)
            change(other)
            with self.assertRaises(sqlgen.DefinitionError) as e:
                sqlgen.check_group(other, [a])
            self.assertIn(field, str(e.exception))
        # Its own aggregate and reset value are free.
        other = copy.deepcopy(b)
        other["spec"].update(function="MAX")
        other["spec"]["reset"]["value"] = "NULL"
        sqlgen.check_group(other, [a])

    def test_only_window_features_join_groups(self):
        for f in (self.features["player_dimensions"], self.features["current_loss_streak"]):
            f = copy.deepcopy(f)
            f.setdefault("spec", {})["job_group"] = "bets_10min"
            with self.assertRaises(sqlgen.DefinitionError):
                sqlgen.check_group(f, [])
        self.assertEqual(sqlgen.job_name({**self.features["current_loss_streak"], "spec": {"job_group": "x"}}),
                         "fl-player_feature_store-current_loss_streak")

    def test_direct_kafka_reads_latest_offset(self):
        src = copy.deepcopy(self.sources)
        src["bets"]["materialize"] = None
        script = sqlgen.feature_script(self.store, self.features["bets_last_10min"], src, ENV)
        self.assertIn("CREATE TEMPORARY TABLE src_bets", script)
        self.assertIn("FROM src_bets /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */", script)
        self.assertIn("'properties.group.id'          = 'feature-lake.fl-player_feature_store-bets_last_10min'", script)

    def test_direct_read_of_materialized_kafka(self):
        # bets stays materialized into Fluss; this feature opts out and reads the topic itself.
        f = copy.deepcopy(self.features["bets_last_10min"])
        f["spec"]["direct"] = ["bets"]
        script = sqlgen.feature_script(self.store, f, self.sources, ENV)
        self.assertIn("CREATE TEMPORARY TABLE src_bets", script)
        self.assertIn("FROM src_bets /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */", script)
        self.assertIn("'properties.group.id'          = 'feature-lake.fl-player_feature_store-bets_last_10min'", script)
        self.assertNotIn("fluss.betting.bets ", script)
        self.assertNotIn("FROM fluss.betting.bets", script)
        # Without the choice it reads the Fluss table.
        plain = sqlgen.feature_script(self.store, self.features["bets_last_10min"], self.sources, ENV)
        self.assertNotIn("src_bets", plain)

    def test_direct_ignored_for_non_kafka(self):
        f = copy.deepcopy(self.features["bets_last_10min"])
        f["spec"]["direct"] = ["players"]
        self.assertFalse(sqlgen.reads_direct(f, self.sources["players"]))

    def test_history_and_direct_conflict(self):
        f = copy.deepcopy(self.features["avg_stake_7d"])
        f["spec"]["direct"] = ["bets"]
        with self.assertRaises(sqlgen.DefinitionError):
            sqlgen.feature_script(self.store, f, self.sources, ENV)

    def test_expert_direct(self):
        f = {"store": "player_feature_store", "name": "x", "mode": "sql", "sources": ["bets"],
             "spec": {"direct": ["bets"]}, "outputs": [{"name": "x", "type": "BIGINT"}],
             "sql": "SELECT player_id, COUNT(*) AS x FROM bets_live GROUP BY player_id"}
        script = sqlgen.feature_script(self.store, f, self.sources, ENV)
        self.assertIn("CREATE TEMPORARY TABLE src_bets", script)
        # _history replays the topic (its retention), not the Fluss table and its Iceberg tier.
        self.assertIn("CREATE TEMPORARY VIEW bets_history AS\nSELECT *, PROCTIME() AS proc_time\nFROM src_bets /*+ OPTIONS('scan.startup.mode' = 'earliest-offset') */;", script)
        self.assertNotIn("FROM fluss.betting.bets", script)

    def test_history_needs_fluss(self):
        src = copy.deepcopy(self.sources)
        src["bets"]["materialize"] = None
        with self.assertRaises(sqlgen.DefinitionError):
            sqlgen.feature_script(self.store, self.features["avg_stake_7d"], src, ENV)

    def test_avro_source(self):
        s = {"name": "orders", "kind": "kafka", "format": "avro",
             "connection": {"topic": "orders", "startup": "latest", "subject": "orders-value"},
             "columns": [{"name": "order_id", "type": "STRING"}, {"name": "ts", "type": "TIMESTAMP(3)"}],
             "watermark": {"column": "ts", "delay_seconds": 1}}
        ddl = sqlgen.source_ddl(s, "job", ENV)
        self.assertIn("'format'                       = 'avro-confluent'", ddl)
        self.assertIn("'avro-confluent.url'           = 'http://sr.example:7788/api/v1/confluent'", ddl)
        self.assertIn("'avro-confluent.subject'       = 'orders-value'", ddl)
        self.assertIn("WATERMARK FOR ts AS ts - INTERVAL '1' SECOND", ddl)

    def test_mysql_cdc(self):
        s = {"name": "accounts", "kind": "cdc_mysql",
             "connection": {"host": "db", "port": 3306, "database": "shop", "table": "accounts",
                            "username": "u", "password": "p"},
             "columns": [{"name": "id", "type": "BIGINT"}, {"name": "tier", "type": "STRING"}],
             "primary_key": ["id"]}
        ddl = sqlgen.source_ddl(s, "job-a", ENV)
        self.assertIn("'connector'        = 'mysql-cdc'", ddl)
        self.assertIn("PRIMARY KEY (id) NOT ENFORCED", ddl)
        self.assertNotEqual(sqlgen.mysql_server_id(s, "job-a"), sqlgen.mysql_server_id(s, "job-b"))

    def test_cdc_needs_primary_key(self):
        s = dict(self.sources["players"], primary_key=[])
        with self.assertRaises(sqlgen.DefinitionError):
            sqlgen.source_ddl(s, "job", ENV)

    def test_slots_are_per_job(self):
        p = self.sources["players"]
        a, b = sqlgen.slot_name(p, "job-a"), sqlgen.slot_name(p, "job-b")
        self.assertNotEqual(a, b)
        self.assertLessEqual(len(a), 63)
        self.assertRegex(a, r"^[a-z0-9_]+$")

    def test_filter_view(self):
        f = copy.deepcopy(self.features["bets_last_10min"])
        f["name"] = "live_bets_10min"
        f["spec"]["filter"] = "bet_type = 'live'"
        f["outputs"] = [{"name": "live_bets_10min", "type": "BIGINT"}]
        script = sqlgen.feature_script(self.store, f, self.sources, ENV)
        self.assertIn("CREATE TEMPORARY VIEW live_bets_10min_events AS\nSELECT * FROM bets_live\nWHERE bet_type = 'live';", script)
        self.assertIn("HOP(TABLE live_bets_10min_events,", script)

    def test_processing_last_updated(self):
        f = copy.deepcopy(self.features["bets_last_10min"])
        f["last_updated"] = "processing"
        script = sqlgen.feature_script(self.store, f, self.sources, ENV)
        self.assertIn("CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS last_updated_at", script)

    def test_expert_full_script(self):
        f = {"store": "player_feature_store", "name": "x", "mode": "sql", "sources": ["bets"],
             "outputs": [{"name": "x", "type": "BIGINT"}],
             "sql": "INSERT INTO ${STORE} (player_id, x) SELECT player_id, 1 FROM bets_live"}
        script = sqlgen.feature_script(self.store, f, self.sources, ENV)
        self.assertIn("INSERT INTO fluss.betting.player_feature_store (player_id, x) SELECT player_id, 1 FROM bets_live;", script)

    def test_preview(self):
        setup, select = sqlgen.preview_query(self.store, self.features["bets_last_10min"], self.sources, ENV, 5)
        self.assertTrue(select.startswith("SELECT * FROM (\nSELECT\n  player_id,"))
        self.assertTrue(select.endswith(") LIMIT 5"))
        self.assertIn("CREATE TEMPORARY VIEW bets_live", setup)

    def test_runtime_settings(self):
        f = copy.deepcopy(self.features["avg_stake_7d"])
        f["spec"]["runtime"] = {"parallelism": 4, "state_backend": "rocksdb",
                                "checkpoint_interval": {"size": 2, "unit": "MINUTE"}, "state_ttl": {"size": 1, "unit": "HOUR"}}
        script = sqlgen.feature_script(self.store, f, self.sources, ENV)
        self.assertIn("-- runtime\nSET 'parallelism.default' = '4';\nSET 'state.backend.type' = 'rocksdb';\n"
                      "SET 'state.backend.incremental' = 'true';\nSET 'execution.checkpointing.interval' = '2 min';\n"
                      "SET 'table.exec.state.ttl' = '1 h';\n", script)
        # Only the runtime differs: the same query, so a redeploy keeps the state.
        plain = sqlgen.feature_script(self.store, self.features["avg_stake_7d"], self.sources, ENV)
        self.assertNotIn("-- runtime", plain)
        self.assertEqual(sqlgen.without_runtime(script), plain)
        # The preview never carries them.
        setup, _ = sqlgen.preview_query(self.store, f, self.sources, ENV, 5)
        self.assertNotIn("parallelism.default", setup)

    def test_ingest_runtime(self):
        s = copy.deepcopy(self.sources["bets"])
        s["materialize"]["runtime"] = {"parallelism": 4, "state_backend": "rocksdb",
                                       "checkpoint_interval": {"size": 30, "unit": "SECOND"}}
        script = sqlgen.ingest_script(s, ENV)
        self.assertIn("SET 'parallelism.default' = '4';\nSET 'execution.checkpointing.interval' = '30 s';", script)
        self.assertNotIn("state.backend", script)          # an ingest job has no state to tune
        self.assertEqual(sqlgen.without_runtime(script), sqlgen.ingest_script(self.sources["bets"], ENV))

    def test_runtime_rejects_bad_values(self):
        for rt in ({"parallelism": 0}, {"parallelism": 99}, {"parallelism": "x"}, {"state_backend": "memory"},
                   {"checkpoint_interval": {"size": 0, "unit": "SECOND"}}, {"state_ttl": {"size": 1, "unit": "WEEK"}}):
            with self.assertRaises(sqlgen.DefinitionError, msg=rt):
                sqlgen.runtime_sets(rt)
        self.assertEqual(sqlgen.runtime_sets(None), "")
        self.assertEqual(sqlgen.parallelism({}), 1)

    def test_settlements_are_avro(self):
        ddl = sqlgen.source_ddl(self.sources["bet_settlements"], "job", ENV)
        self.assertIn("'format'                       = 'avro-confluent'", ddl)
        self.assertIn("'avro-confluent.subject'       = 'bet_settlements-value'", ddl)
        self.assertIn("event_ts TIMESTAMP(3),", ddl)
        self.assertNotIn("TO_TIMESTAMP", ddl)
        # The Fluss table keeps the columns the features read.
        cols = [c["name"] for c in sqlgen.physical_columns(self.sources["bet_settlements"])]
        self.assertEqual(cols, ["settlement_id", "bet_id", "player_id", "outcome", "stake", "payout_amount", "event_ts"])

    def test_rejects_bad_identifiers(self):
        with self.assertRaises(sqlgen.DefinitionError):
            sqlgen.check_ident("drop table;")
        with self.assertRaises(sqlgen.DefinitionError):
            sqlgen.check_type("STRING); DROP")
        with self.assertRaises(sqlgen.DefinitionError):
            sqlgen.interval(5, "WEEK")


if __name__ == "__main__":
    unittest.main()
