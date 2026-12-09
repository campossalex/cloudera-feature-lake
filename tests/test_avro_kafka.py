"""datagen/avro_kafka.py: the Confluent wire format against a stub Schema Registry."""
import io
import json
import os
import struct
import sys
import threading
import unittest
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "datagen"))
try:
    import fastavro
    import avro_kafka
except ImportError:          # the venv without the datagen dependencies
    fastavro = avro_kafka = None


class Registry(BaseHTTPRequestHandler):
    seen = []

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        Registry.seen.append((self.path, json.loads(body["schema"])))
        out = json.dumps({"id": 42}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a):
        pass


@unittest.skipIf(avro_kafka is None, "fastavro/requests not installed")
class AvroKafka(unittest.TestCase):
    def setUp(self):
        self.srv = HTTPServer(("127.0.0.1", 0), Registry)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_port}"

    def tearDown(self):
        self.srv.shutdown()

    def test_registers_and_frames(self):
        ser = avro_kafka.AvroValues(self.url, "bet_settlements", "bet_settlement.avsc")
        path, schema = Registry.seen[-1]
        self.assertEqual(path, "/api/v1/confluent/subjects/bet_settlements-value/versions")
        self.assertEqual(schema["name"], "BetSettlement")
        v = {"settlement_id": "SET-1", "bet_id": "BET-1", "player_id": "P-TEST", "outcome": "win",
             "stake": avro_kafka.money(50), "payout_amount": avro_kafka.money(123.45), "event_ts": 1796762450946}
        raw = ser(v)
        magic, sid = struct.unpack(">bI", raw[:5])
        self.assertEqual((magic, sid), (0, 42))
        back = fastavro.schemaless_reader(io.BytesIO(raw[5:]), fastavro.parse_schema(schema))
        self.assertEqual(back["payout_amount"], Decimal("123.45"))
        self.assertEqual(back["player_id"], "P-TEST")
        self.assertEqual(int(back["event_ts"].timestamp() * 1000), 1796762450946)


if __name__ == "__main__":
    unittest.main()
