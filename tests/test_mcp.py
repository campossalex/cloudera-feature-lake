"""The MCP server, through a real MCP client session, against the Lookup API (fake Fluss)
and the app's API (SQLite registry, no Flink), both served on local ports."""
import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import threading
import unittest

from helpers import ROOT, seed

sys.path.insert(0, os.path.join(ROOT, "clients", "python"))
sys.path.insert(0, os.path.join(ROOT, "mcp_server"))

from test_feature_api import fake_fluss  # noqa: E402


def serve(app):
    from werkzeug.serving import make_server
    srv = make_server("127.0.0.1", 0, app, threaded=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


class McpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.modules["fluss"] = fake_fluss
        cls.tmp = tempfile.TemporaryDirectory()
        os.environ["FEATURELAKE_DB"] = f"sqlite:///{cls.tmp.name}/fl.db"
        os.environ["GATEWAY_URL"] = os.environ["FLINK_URL"] = "http://127.0.0.1:1"
        os.environ["KAFKA_BOOTSTRAP"] = "127.0.0.1:1"
        from flask import Flask
        from featurelake import api
        from featurelake.registry import Registry
        Registry().import_(seed())
        api._state.clear()
        app = Flask(__name__)
        app.register_blueprint(api.bp)
        spec = importlib.util.spec_from_file_location("feature_api_mcp", os.path.join(ROOT, "feature_api", "app.py"))
        lookup = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(lookup)
        import time
        for _ in range(50):
            if lookup._fluss["conn"]:
                break
            time.sleep(0.05)
        cls.servers = [serve(app), serve(lookup.app)]
        from featurelake_client import Client
        cls.fl = Client(f"http://127.0.0.1:{cls.servers[1].server_port}",
                        app_url=f"http://127.0.0.1:{cls.servers[0].server_port}")

    @classmethod
    def tearDownClass(cls):
        from featurelake import api
        for s in cls.servers:
            s.shutdown()
        api._state.clear()
        cls.tmp.cleanup()

    def session(self, fn, allow_write=False):
        """Run fn(client_session) against a fresh server over the MCP protocol."""
        import server
        from mcp.shared.memory import create_connected_server_and_client_session
        mcp = server.build(self.fl, allow_write=allow_write)

        async def go():
            async with create_connected_server_and_client_session(mcp._mcp_server) as s:
                return await fn(s)
        return asyncio.run(go())

    def call(self, name, args=None, allow_write=False):
        async def fn(s):
            return await s.call_tool(name, args or {})
        r = self.session(fn, allow_write)
        text = r.content[0].text if r.content else ""
        return r.isError, (text if r.isError else json.loads(text))

    def test_tools_listed(self):
        async def names(s):
            return {t.name: t for t in (await s.list_tools()).tools}
        read = self.session(names)
        self.assertIn("get_features", read)
        self.assertIn("lineage", read)
        self.assertNotIn("deploy_feature", read)                   # write tools: off unless allowed
        self.assertTrue(read["get_features"].annotations.readOnlyHint)
        write = self.session(names, allow_write=True)
        self.assertIn("deploy_feature", write)
        self.assertTrue(write["deploy_feature"].annotations.destructiveHint)

    def test_get_features(self):
        err, r = self.call("get_features", {"store": "player_feature_store", "key": "BOT_001", "params": {"stake": 50}})
        self.assertFalse(err, r)
        self.assertEqual(r["features"]["bets_last_10min"], 23)
        self.assertIn("stake_ratio", r["features"])                # an expression column, computed
        err, r = self.call("get_features", {"store": "player_feature_store", "key": "NOPE"})
        self.assertFalse(r["found"])
        err, r = self.call("get_features", {"store": "nope", "key": "x"})
        self.assertTrue(err)
        self.assertIn("not found", r)

    def test_batch_and_set(self):
        err, r = self.call("get_features_batch", {"store": "player_feature_store", "keys": ["BOT_001", "NOPE"]})
        self.assertEqual([x["found"] for x in r["results"]], [True, False])
        err, r = self.call("get_features_batch", {"store": "player_feature_store", "keys": [str(i) for i in range(101)]})
        self.assertTrue(err)
        err, r = self.call("get_feature_set", {"name": "risk_model_v1", "key": "BOT_001", "params": {"stake": 120}})
        self.assertFalse(err, r)
        self.assertEqual(r["features"]["bets_last_10min"], 23)
        self.assertEqual(r["set"], "risk_model_v1")

    def test_explain_value(self):
        err, r = self.call("explain_value", {"store": "player_feature_store", "key": "NOPE", "column": "bets_last_10min"})
        self.assertFalse(err, r)
        self.assertTrue(r["defaulted"])
        self.assertEqual(r["feature"], "bets_last_10min")
        self.assertEqual(r["checks"]["max"], 500)
        self.assertEqual(r["job"], "fl-player_feature_store-bets_last_10min")
        err, r = self.call("explain_value", {"store": "player_feature_store", "key": "BOT_001", "column": "stake_ratio"})
        self.assertEqual(r["params_needed"], ["stake"])
        err, r = self.call("explain_value", {"store": "player_feature_store", "key": "BOT_001", "column": "nope"})
        self.assertTrue(err)

    def test_catalog(self):
        err, r = self.call("search_features", {"query": "#fraud"})
        names = {x["feature"] for x in r["items"]}
        self.assertIn("bets_last_10min", names)
        self.assertNotIn("player_dimensions", names)
        err, r = self.call("search_features", {"query": "login countries"})
        self.assertEqual([x["feature"] for x in r["items"]], ["geo_mismatches_15min"])
        err, r = self.call("list_stores")
        self.assertEqual(r["items"][0]["key"], "player_id")
        err, r = self.call("describe_feature", {"store": "player_feature_store", "feature": "bets_last_10min"})
        self.assertIn("INSERT INTO", r["sql"])
        self.assertEqual(r["definition"]["template"], "window_agg")

    def test_lineage(self):
        err, r = self.call("lineage", {"kind": "source", "name": "bets"})
        self.assertFalse(err, r)
        self.assertIn("player_feature_store.bets_last_10min", r["features"])
        self.assertEqual(r["feature_sets"], ["risk_model_v1"])
        err, r = self.call("lineage", {"kind": "feature", "name": "player_feature_store.geo_mismatches_15min"})
        self.assertEqual(r["sources"], ["login_events"])
        self.assertEqual(r["feature_sets"], ["risk_model_v1"])
        err, r = self.call("lineage", {"kind": "store", "name": "player_feature_store"})
        self.assertIn("bets", r["sources"])

    def test_ops_and_errors(self):
        err, r = self.call("job_status", {"name": "bets_last_10min"})
        self.assertFalse(err, r)
        self.assertEqual(r["items"][0]["name"], "fl-player_feature_store-bets_last_10min")
        err, r = self.call("recent_alerts", {"limit": 5})
        self.assertEqual(r["items"], [])
        err, r = self.call("feature_trend", {"store": "player_feature_store", "feature": "bets_last_10min", "days": 400})
        self.assertTrue(err)                                       # the app refuses days outside 1..365

    def test_authoring(self):
        definition = {"name": "payout_sum_30min", "mode": "wizard",
                      "spec": {"template": "window_agg", "source": "bet_settlements", "function": "SUM",
                               "argument": "payout", "window": {"size": 30, "unit": "MINUTE"}, "time": "processing"},
                      "outputs": [{"name": "payout_sum_30min", "type": "DOUBLE", "role": "feature"}],
                      "last_updated": "event"}
        err, r = self.call("draft_feature", {"store": "player_feature_store", "definition": definition}, allow_write=True)
        self.assertFalse(err, r)
        self.assertIn("fl-player_feature_store-payout_sum_30min", json.dumps(r))
        err, r = self.call("set_serving_rules", {"store": "player_feature_store", "max_staleness": 600,
                                                 "defaults": {"current_loss_streak": 0}}, allow_write=True)
        self.assertFalse(err, r)
        st = self.fl.store_detail("player_feature_store")
        self.assertEqual(st["max_staleness"], 600)
        f = self.fl.feature("player_feature_store", "current_loss_streak")
        self.assertEqual(f["outputs"][0]["default"], 0)
        self.fl.update_store("player_feature_store", max_staleness=3600)

    def test_http_auth(self):
        import server
        from starlette.testclient import TestClient
        mcp = server.build(self.fl, allow_write=False)
        with TestClient(server.http_app(mcp, token="t0k")) as c:
            self.assertEqual(c.get("/health").json()["write_tools"], False)
            init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                    "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}}
            hdr = {"Accept": "application/json, text/event-stream"}
            self.assertEqual(c.post("/mcp", json=init, headers=hdr).status_code, 401)
            r = c.post("/mcp", json=init, headers={**hdr, "Authorization": "Bearer t0k"})
            self.assertEqual(r.status_code, 200, r.text)
            self.assertEqual(r.json()["result"]["serverInfo"]["name"], "featurelake")
