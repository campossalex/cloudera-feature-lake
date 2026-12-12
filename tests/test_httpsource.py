"""HTTP API sources: definition checks, the http-scan options, secrets, and discovery and
samples against a local API (the paginated sync itself is tested in Java, in
connectors/flink-http-scan)."""
import copy
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from helpers import ENV, ROOT, seed

from featurelake import httpsource, sqlgen
from featurelake.registry import Registry
from featurelake.sqlgen import DefinitionError

sys.path.insert(0, os.path.join(ROOT, "datagen"))


class Api(BaseHTTPRequestHandler):
    """A GraphQL-ish endpoint and a REST one, with records nested in the response."""
    def log_message(self, *a):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        Api.last = {"path": self.path, "body": body, "auth": self.headers.get("Authorization")}
        if self.headers.get("Authorization") != "Bearer s3cret":
            return self._send(401, {"error": "unauthorized"})
        edges = [{"node": {"id": f"o{i}", "total": {"amount": 10.5 * i, "currency": "EUR"},
                           "updatedAt": f"2024-05-0{i}T10:00:00Z", "tags": ["a", "b"]}} for i in range(1, 4)]
        self._send(200, {"data": {"orders": {"edges": edges, "pageInfo": {"endCursor": "3", "hasNextPage": False}}}})

    def do_GET(self):
        Api.last = {"path": self.path}
        self._send(200, {"items": [{"id": 1, "name": "a", "active": True}, {"id": 2, "name": "b", "active": False}]})

    def _send(self, status, doc):
        b = json.dumps(doc).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)


def generic(base, **over):
    """A source defined in the Generic form only: GraphQL, body cursor, [*] records."""
    src = {"name": "shop_orders", "kind": "http",
           "connection": {"preset": "generic", "url": base, "method": "POST",
                          "body": {"query": "query($after: String) { orders(after: $after, query: \"updated_at:>{since}\") { ... } }",
                                   "variables": {}},
                          "records_path": "data.orders.edges[*].node",
                          "pagination": {"type": "cursor", "cursor_path": "data.orders.pageInfo.endCursor",
                                         "cursor_param": "body:variables.after", "has_more_path": "data.orders.pageInfo.hasNextPage"},
                          "incremental": {"field": "updatedAt", "initial": "2024-01-01T00:00:00Z"},
                          "interval_s": 300,
                          "auth": {"type": "bearer", "token": "${SHOP_TOKEN}"}},
           "columns": [{"name": "id", "type": "STRING"},
                       {"name": "amount", "type": "DOUBLE", "path": "total.amount"},
                       {"name": "updated_at", "type": "TIMESTAMP(3)", "path": "updatedAt"}],
           "primary_key": ["id"],
           "materialize": {"database": "shop", "table": "orders"}}
    src["connection"].update(over)
    return src


class HttpSourceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def test_generic_options(self):
        src = generic(self.url + "/graphql")
        httpsource.validate(src)
        o = httpsource.options(src)
        self.assertEqual(o["connector"], "http-scan")
        self.assertEqual(o["pagination.type"], "cursor")
        self.assertEqual(o["pagination.cursor.param"], "body:variables.after")
        self.assertEqual(o["pagination.has-more.path"], "data.orders.pageInfo.hasNextPage")
        self.assertEqual(o["records.path"], "data.orders.edges[*].node")
        self.assertEqual(o["auth.token"], "${SHOP_TOKEN}")             # a reference, never the secret
        self.assertEqual(o["json.path.amount"], "total.amount")
        self.assertNotIn("json.path.id", o)                            # the name is the path
        self.assertEqual(o["interval"], "300 s")
        self.assertIn("{since}", o["body"])

    def test_every_preset_is_valid(self):
        for name, p in httpsource.PRESETS.items():
            src = {"name": "p_" + name, "kind": "http", "connection": copy.deepcopy(p["connection"]),
                   "columns": [{"name": "id", "type": "STRING"}], "materialize": {"database": "crm"}}
            httpsource.validate(src)
            self.assertEqual(httpsource.options(src)["connector"], "http-scan", name)

    def test_validation(self):
        bad = [
            ({"url": "ftp://x"}, "url must start"),
            ({"pagination": {"type": "cursor", "cursor_path": "next"}}, "cursor_param"),
            ({"pagination": {"type": "offset", "offset_param": "query:offset"}}, "limit"),
            ({"pagination": {"type": "scroll"}}, "pagination type"),
            ({"pagination": {"type": "page", "page_param": "header:p"}}, "query:<param>"),
            ({"auth": {"type": "bearer", "token": "abc123-literal"}}, "environment variable"),
            ({"auth": {"type": "basic", "username": "me"}}, "password"),
            ({"body": "{not json"}, "not JSON"),
        ]
        for over, msg in bad:
            with self.subTest(msg):
                with self.assertRaises(DefinitionError) as e:
                    httpsource.validate(generic(self.url, **over))
                self.assertIn(msg, str(e.exception))
        src = generic(self.url)
        src["materialize"] = None
        with self.assertRaises(DefinitionError):
            httpsource.validate(src)

    def test_registry_keeps_only_references(self):
        reg = Registry("sqlite:///:memory:")
        reg.save_source(generic(self.url + "/graphql"), create=True)
        self.assertEqual(reg.source("shop_orders")["connection"]["auth"]["token"], "${SHOP_TOKEN}")
        literal = generic(self.url, auth={"type": "bearer", "token": "s3cret"})
        literal["name"] = "leaky"
        with self.assertRaises(DefinitionError):
            reg.save_source(literal, create=True)

    def test_secrets_are_filled_only_at_submit(self):
        script = sqlgen.ingest_script(generic(self.url + "/graphql"), ENV)
        self.assertIn("ADD JAR '/opt/feature-lake/connectors/flink-http-scan.jar';", script)
        self.assertIn("${SHOP_TOKEN}", script)
        self.assertNotIn("s3cret", script)
        self.assertIn("'auth.token'", httpsource.resolve(script, {"SHOP_TOKEN": "s3cret"}))
        self.assertIn("s3cret", httpsource.resolve(script, {"SHOP_TOKEN": "s3cret"}))
        with self.assertRaises(DefinitionError) as e:
            httpsource.resolve(script, {})
        self.assertIn("SHOP_TOKEN", str(e.exception))

    def test_discover_and_sample_a_generic_api(self):
        env = {"SHOP_TOKEN": "s3cret"}
        src = generic(self.url + "/graphql")
        d = httpsource.discover({"name": "x", "kind": "http", "connection": src["connection"]}, env)
        self.assertEqual(d["records"], 3)
        by = {c["path"]: c for c in d["columns"]}
        self.assertEqual(by["total.amount"]["type"], "DOUBLE")
        self.assertEqual(by["total.amount"]["name"], "amount")
        self.assertEqual(by["total.currency"]["name"], "currency")
        self.assertEqual(by["updatedAt"]["type"], "TIMESTAMP(3)")
        self.assertEqual(by["updatedAt"]["name"], "updated_at")
        self.assertEqual(by["tags"]["type"], "STRING")
        self.assertIn("2024-01-01T00:00:00Z", json.dumps(Api.last["body"]))     # {since} from the initial value
        cols, rows = httpsource.sample(src, 2, env)
        self.assertEqual(cols, ["id", "amount", "updated_at"])
        self.assertEqual(rows, [["o1", 10.5, "2024-05-01T10:00:00Z"], ["o2", 21.0, "2024-05-02T10:00:00Z"]])
        with self.assertRaises(DefinitionError) as e:                     # a wrong token is reported
            httpsource.sample(src, 2, {"SHOP_TOKEN": "nope"})
        self.assertIn("401", str(e.exception))

    def test_rest_get_with_params(self):
        src = generic(self.url + "/items", method="GET", body=None, records_path="items",
                      params={"updated_since": "{since}", "limit": "2"}, pagination={"type": "none"},
                      auth={"type": "none"})
        cols, rows = httpsource.sample({**src, "columns": [{"name": "id", "type": "BIGINT"}, {"name": "active", "type": "BOOLEAN"}]})
        self.assertEqual(rows, [[1, True], [2, False]])
        self.assertIn("updated_since=2024-01-01T00%3A00%3A00Z", Api.last["path"])


class SeedAndMockTest(unittest.TestCase):
    def test_seed_crm_source(self):
        d = seed()
        crm = next(s for s in d["sources"] if s["name"] == "crm_contacts")
        httpsource.validate(crm)
        self.assertTrue(sqlgen.is_materialized(crm))
        self.assertEqual(sqlgen.fluss_table(crm), "fluss.betting.crm_contacts")
        f = next(f for f in d["features"] if f["name"] == "crm_profile")
        script = sqlgen.feature_script(d["stores"][0], f, {s["name"]: s for s in d["sources"]}, ENV)
        self.assertIn("fluss.betting.crm_contacts", script)
        self.assertNotIn("http-scan", script)                 # features read Fluss, never the API

    def test_mock_hubspot_pages_and_caps(self):
        import mock_crm
        from flask import Flask
        app = Flask("t")
        app.register_blueprint(mock_crm.bp)
        mock_crm._contacts.clear()
        mock_crm._load_players = lambda: [f"P-{i:04d}" for i in range(250)]
        mock_crm._refresh_players()
        c = app.test_client()
        body = {"filterGroups": [{"filters": [{"propertyName": "lastmodifieddate", "operator": "GT", "value": "0"}]}],
                "limit": 100}
        seen, after, pages = set(), None, 0
        while True:
            r = c.post("/crm/v3/objects/contacts/search", json={**body, **({"after": after} if after else {})}).get_json()
            seen |= {x["properties"]["player_id"] for x in r["results"]}
            pages += 1
            after = (r.get("paging") or {}).get("next", {}).get("after")
            if not after:
                break
        self.assertEqual((len(seen), pages), (250, 3))
        # only what changed since a timestamp
        latest = max(x["_ms"] for x in mock_crm._contacts.values())
        mock_crm._churn()
        r = c.post("/crm/v3/objects/contacts/search", json={**body, "filterGroups": [{"filters": [
            {"propertyName": "lastmodifieddate", "operator": "GT", "value": str(latest)}]}]}).get_json()
        self.assertEqual(r["total"], 5)
        # HubSpot's 10,000-result cap
        self.assertEqual(c.post("/crm/v3/objects/contacts/search", json={**body, "after": "9950"}).status_code, 400)


if __name__ == "__main__":
    unittest.main()
