# Purpose: Avro values for Kafka, with their schema in Cloudera Schema Registry.
#
# The schema is registered through Schema Registry's Confluent-compatible API
# (<registry>/api/v1/confluent), and each value is written in the Confluent wire format:
# a 0 byte, the 4-byte schema id, then the Avro binary. That framing is what Flink SQL's
# 'avro-confluent' format reads, so the Kafka sources registered in the app (format avro,
# subject <topic>-value) read these topics. The schema, its versions and its compatibility
# all live in the cluster's Schema Registry service.

import json
import os
import struct
import time
from decimal import Decimal
from io import BytesIO

import requests
from fastavro import parse_schema, schemaless_writer

SCHEMAS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schemas")


def confluent_url(registry_url):
    return registry_url.rstrip("/") + "/api/v1/confluent"


def register(registry_url, subject, schema, attempts=12, wait=5):
    """Register (or find) the schema under the subject; returns its id. Retries while
    Schema Registry is starting."""
    url = f"{confluent_url(registry_url)}/subjects/{subject}/versions"
    last = None
    for _ in range(attempts):
        try:
            r = requests.post(url, json={"schema": json.dumps(schema)},
                              headers={"Content-Type": "application/vnd.schemaregistry.v1+json"}, timeout=10)
            if r.status_code < 300:
                return int(r.json()["id"])
            last = f"HTTP {r.status_code}: {r.text[:300]}"
            if r.status_code in (400, 401, 403, 409, 422):
                break     # won't get better by waiting: a bad or incompatible schema, or no access
        except requests.RequestException as e:
            last = str(e)
        time.sleep(wait)
    raise RuntimeError(f"could not register subject {subject} in Schema Registry at {registry_url}: {last}")


def money(x):
    """A DECIMAL(12,2) value."""
    return Decimal(str(x)).quantize(Decimal("0.01"))


def now_millis():
    return int(time.time() * 1000)


class AvroValues:
    """value_serializer for one topic: AvroValues(url, "bet_settlements", "bet_settlement.avsc")."""

    def __init__(self, registry_url, topic, schema_file, subject=None):
        with open(os.path.join(SCHEMAS, schema_file)) as f:
            raw = json.load(f)
        self.subject = subject or f"{topic}-value"
        self.schema_id = register(registry_url, self.subject, raw)
        self.schema = parse_schema(raw)
        self.header = struct.pack(">bI", 0, self.schema_id)

    def __call__(self, value):
        buf = BytesIO()
        buf.write(self.header)
        schemaless_writer(buf, self.schema, value)
        return buf.getvalue()
