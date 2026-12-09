"""Schema discovery for the source wizard: what columns a topic, a Fluss table or a
database table has, as Flink column types. The admin reviews and edits the result.

  Kafka JSON   sample up to N recent messages and infer each field's type
  Kafka Avro   the latest schema of the subject from Cloudera Schema Registry
               (Confluent-compatible API), mapped Avro → Flink
  Fluss        DESCRIBE through the SQL Gateway
  PostgreSQL   information_schema + the primary key
  MySQL        information_schema + the primary key
"""
import json
import re

import requests

from .gateway import GatewayError, close_session, open_session, query_rows, short_error
from .sqlgen import session_prelude

TS_FORMATS = [
    (re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$"), "yyyy-MM-dd HH:mm:ss.SSS"),
    (re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"), "yyyy-MM-dd HH:mm:ss"),
    (re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z?$"), None),   # ISO-8601: TIMESTAMP(3) parses it
]


class DiscoveryError(Exception):
    pass


# ── Kafka JSON ───────────────────────────────────────────────────────────────

def _json_type(values):
    vals = [v for v in values if v is not None]
    if not vals:
        return "STRING"
    if all(isinstance(v, bool) for v in vals):
        return "BOOLEAN"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
        return "BIGINT"
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
        return "DOUBLE"
    if all(isinstance(v, dict) for v in vals):
        return "STRING"    # nested objects: read as text (JSON_VALUE in a computed column)
    if all(isinstance(v, list) for v in vals):
        inner = _json_type([x for v in vals for x in v])
        return f"ARRAY<{inner}>"
    return "STRING"


def infer_json(messages):
    """Columns from sample JSON objects, in first-seen order, with suggestions for an
    event-time column (a string that looks like a timestamp, or an epoch-millis number)."""
    order, values = [], {}
    for m in messages:
        if not isinstance(m, dict):
            continue
        for k, v in m.items():
            if k not in values:
                order.append(k)
                values[k] = []
            values[k].append(v)
    if not order:
        raise DiscoveryError("no JSON object in the sample")
    columns, suggestions = [], []
    for k in order:
        t = _json_type(values[k])
        columns.append({"name": k, "type": t})
        sample = next((v for v in values[k] if v is not None), None)
        if t == "STRING" and isinstance(sample, str):
            for rx, fmt in TS_FORMATS:
                if rx.match(sample):
                    expr = f"TO_TIMESTAMP({k}, '{fmt}')" if fmt else f"CAST({k} AS TIMESTAMP(3))"
                    suggestions.append({"column": k, "event_time": {"name": f"{k}_ts" if not k.endswith("_ts") else f"{k}_parsed",
                                                                     "type": "TIMESTAMP(3)", "expr": expr}})
                    break
        if t == "BIGINT" and isinstance(sample, int) and 1_000_000_000_000 < sample < 10_000_000_000_000:
            suggestions.append({"column": k, "event_time": {"name": f"{k}_ts", "type": "TIMESTAMP(3)",
                                                             "expr": f"TO_TIMESTAMP_LTZ({k}, 3)"}})
    return columns, suggestions


def sample_kafka(bootstrap, topic, limit=50, timeout_s=8):
    """The last `limit` messages of a topic (spread over its partitions), decoded as text."""
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                             consumer_timeout_ms=timeout_s * 1000, request_timeout_ms=15000,
                             api_version_auto_timeout_ms=10000)
    try:
        parts = consumer.partitions_for_topic(topic)
        if not parts:
            raise DiscoveryError(f"topic {topic} does not exist (or has no partitions)")
        tps = [TopicPartition(topic, p) for p in sorted(parts)]
        consumer.assign(tps)
        ends = consumer.end_offsets(tps)
        begins = consumer.beginning_offsets(tps)
        per = max(1, limit // len(tps))
        for tp in tps:
            consumer.seek(tp, max(begins[tp], ends[tp] - per))
        out = []
        for msg in consumer:
            out.append(msg.value)
            if len(out) >= limit:
                break
        return out, {f"{tp.partition}": ends[tp] for tp in tps}
    finally:
        consumer.close()


def discover_kafka_json(bootstrap, topic, limit=50):
    raw, ends = sample_kafka(bootstrap, topic, limit)
    msgs = []
    for v in raw:
        try:
            msgs.append(json.loads(v))
        except (ValueError, TypeError):
            pass
    if not msgs:
        raise DiscoveryError(f"no JSON message in the last {limit} of topic {topic}"
                             + (" (the topic is empty)" if not raw else " (are they Avro? pick format avro)"))
    columns, suggestions = infer_json(msgs)
    return {"columns": columns, "suggestions": suggestions, "sample": msgs[:5], "end_offsets": ends}


# ── Kafka Avro (Schema Registry) ─────────────────────────────────────────────

def avro_to_flink(t, nullable=False):
    """Avro schema (parsed JSON) → Flink type string."""
    if isinstance(t, list):
        non_null = [x for x in t if x != "null"]
        if len(non_null) == 1:
            return avro_to_flink(non_null[0], True)
        return "STRING"    # a real union: no Flink equivalent, read as text is not possible either
    if isinstance(t, str):
        return {"string": "STRING", "int": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE",
                "boolean": "BOOLEAN", "bytes": "BYTES", "null": "STRING"}.get(t, "STRING")
    logical = t.get("logicalType")
    base = t.get("type")
    if logical == "timestamp-millis":
        return "TIMESTAMP(3)"
    if logical == "timestamp-micros":
        return "TIMESTAMP(6)"
    if logical in ("local-timestamp-millis",):
        return "TIMESTAMP(3)"
    if logical == "date":
        return "DATE"
    if logical == "time-millis":
        return "TIME(3)"
    if logical == "decimal":
        return f"DECIMAL({t.get('precision', 38)},{t.get('scale', 0)})"
    if logical == "uuid":
        return "STRING"
    if base == "record":
        fields = ", ".join(f"`{f['name']}` {avro_to_flink(f['type'])}" for f in t.get("fields", []))
        return f"ROW<{fields}>"
    if base == "array":
        return f"ARRAY<{avro_to_flink(t.get('items'))}>"
    if base == "map":
        return f"MAP<STRING, {avro_to_flink(t.get('values'))}>"
    if base == "enum":
        return "STRING"
    if base == "fixed":
        return "BYTES"
    return avro_to_flink(base, nullable)


def avro_columns(schema):
    if not isinstance(schema, dict) or schema.get("type") != "record":
        raise DiscoveryError("the subject's schema is not an Avro record")
    cols = []
    for f in schema.get("fields", []):
        cols.append({"name": f["name"], "type": avro_to_flink(f["type"]), "doc": f.get("doc")})
    return cols


def discover_kafka_avro(confluent_url, subject):
    url = f"{confluent_url.rstrip('/')}/subjects/{subject}/versions/latest"
    try:
        r = requests.get(url, timeout=10)
    except requests.RequestException as e:
        raise DiscoveryError(f"Schema Registry not reachable at {confluent_url}: {e}")
    if r.status_code == 404:
        raise DiscoveryError(f"no subject {subject} in Schema Registry ({url})")
    if r.status_code >= 400:
        raise DiscoveryError(f"Schema Registry answered {r.status_code}: {r.text[:300]}")
    body = r.json()
    schema = json.loads(body["schema"]) if isinstance(body.get("schema"), str) else body.get("schema")
    cols = avro_columns(schema)
    suggestions = [{"column": c["name"], "event_time": None, "watermark": True}
                   for c in cols if c["type"].startswith("TIMESTAMP")]
    return {"columns": cols, "suggestions": suggestions, "schema": schema,
            "subject": subject, "version": body.get("version"), "id": body.get("id")}


def list_subjects(confluent_url):
    r = requests.get(f"{confluent_url.rstrip('/')}/subjects", timeout=10)
    r.raise_for_status()
    return r.json()


def list_topics(bootstrap):
    from kafka import KafkaConsumer
    c = KafkaConsumer(bootstrap_servers=bootstrap, request_timeout_ms=15000, api_version_auto_timeout_ms=10000)
    try:
        return sorted(t for t in c.topics() if not t.startswith("_") and not t.startswith("__"))
    finally:
        c.close()


def topic_partitions(bootstrap, topic):
    """The number of partitions of a topic, or None (unreachable, or no such topic)."""
    from kafka import KafkaConsumer
    try:
        c = KafkaConsumer(bootstrap_servers=bootstrap, request_timeout_ms=8000, api_version_auto_timeout_ms=5000)
    except Exception:
        return None
    try:
        parts = c.partitions_for_topic(topic)
        return len(parts) if parts else None
    finally:
        c.close()


# ── Fluss ────────────────────────────────────────────────────────────────────

def discover_fluss(env, database, table=None):
    session = open_session("fl-discover")
    try:
        for stmt in session_prelude(env).split(";\n"):
            if stmt.strip():
                query_rows(session, stmt)
        if not database:
            return {"databases": [r[0] for r in query_rows(session, "SHOW DATABASES IN fluss")[1]]}
        if not table:
            return {"tables": sorted(r[0] for r in query_rows(session, f"SHOW TABLES IN fluss.`{database}`")[1])}
        names, rows = query_rows(session, f"DESCRIBE fluss.`{database}`.`{table}`")
        cols, pk, wm = [], [], None
        for r in rows:
            d = dict(zip(names, r))
            cols.append({"name": d["name"], "type": d["type"].replace(" NOT NULL", "")})
            if d.get("key") and "PRI" in str(d["key"]):
                pk.append(d["name"])
            if d.get("watermark"):
                m = re.search(r"-\s*INTERVAL\s*'(\d+)'\s*SECOND", str(d["watermark"]), re.I)
                wm = {"column": d["name"], "delay_seconds": int(m.group(1)) if m else 0}
        _, create = query_rows(session, f"SHOW CREATE TABLE fluss.`{database}`.`{table}`")
        ddl = create[0][0] if create else ""
        return {"columns": cols, "primary_key": pk, "watermark": wm,
                "tiered": "'table.datalake.enabled' = 'true'" in ddl, "ddl": ddl}
    except GatewayError as e:
        raise DiscoveryError(short_error(str(e)))
    finally:
        close_session(session)


# ── databases (CDC) ──────────────────────────────────────────────────────────

PG_TYPES = {"character varying": "STRING", "varchar": "STRING", "text": "STRING", "character": "STRING",
            "char": "STRING", "uuid": "STRING", "json": "STRING", "jsonb": "STRING",
            "smallint": "SMALLINT", "integer": "INT", "bigint": "BIGINT", "real": "FLOAT",
            "double precision": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE", "bytea": "BYTES",
            "timestamp without time zone": "TIMESTAMP(6)", "timestamp with time zone": "TIMESTAMP_LTZ(6)",
            "time without time zone": "TIME"}


def pg_type(data_type, precision, scale):
    if data_type == "numeric":
        return f"DECIMAL({precision or 38},{scale or 0})"
    return PG_TYPES.get(data_type, "STRING")


def discover_postgres(c, table=None):
    import psycopg2
    try:
        conn = psycopg2.connect(host=c["host"], port=int(c.get("port", 5432)), dbname=c["database"],
                                user=c["username"], password=c.get("password", ""), connect_timeout=8)
    except psycopg2.Error as e:
        raise DiscoveryError(f"could not connect to PostgreSQL: {e}".strip())
    schema = c.get("schema", "public")
    try:
        cur = conn.cursor()
        if not table:
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s "
                        "AND table_type = 'BASE TABLE' ORDER BY 1", [schema])
            tables = [r[0] for r in cur.fetchall()]
            cur.execute("SHOW wal_level")
            wal = cur.fetchone()[0]
            return {"tables": tables, "wal_level": wal,
                    "warning": None if wal == "logical" else "wal_level is not logical: CDC will not work"}
        cur.execute("SELECT column_name, data_type, numeric_precision, numeric_scale FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", [schema, table])
        cols = [{"name": n, "type": pg_type(t, p, s)} for n, t, p, s in cur.fetchall()]
        if not cols:
            raise DiscoveryError(f"no table {schema}.{table}")
        cur.execute("""SELECT a.attname FROM pg_index i
                       JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                       WHERE i.indrelid = %s::regclass AND i.indisprimary""", [f'"{schema}"."{table}"'])
        pk = [r[0] for r in cur.fetchall()]
        return {"columns": cols, "primary_key": pk}
    except psycopg2.Error as e:
        raise DiscoveryError(str(e).strip())
    finally:
        conn.close()


MYSQL_TYPES = {"varchar": "STRING", "char": "STRING", "text": "STRING", "mediumtext": "STRING", "longtext": "STRING",
               "tinytext": "STRING", "enum": "STRING", "set": "STRING", "json": "STRING",
               "tinyint": "TINYINT", "smallint": "SMALLINT", "mediumint": "INT", "int": "INT", "bigint": "BIGINT",
               "float": "FLOAT", "double": "DOUBLE", "date": "DATE", "time": "TIME",
               "binary": "BYTES", "varbinary": "BYTES", "blob": "BYTES", "bit": "BOOLEAN", "year": "INT"}


def mysql_type(data_type, column_type, precision, scale, dt_precision):
    if column_type.startswith("tinyint(1)"):
        return "BOOLEAN"
    if data_type == "decimal":
        return f"DECIMAL({precision or 38},{scale or 0})"
    if data_type == "datetime":
        return f"TIMESTAMP({dt_precision or 0})"
    if data_type == "timestamp":
        return f"TIMESTAMP_LTZ({dt_precision or 0})"
    if "unsigned" in column_type and data_type == "bigint":
        return "DECIMAL(20,0)"
    if "unsigned" in column_type and data_type == "int":
        return "BIGINT"
    return MYSQL_TYPES.get(data_type, "STRING")


def discover_mysql(c, table=None):
    import pymysql
    try:
        conn = pymysql.connect(host=c["host"], port=int(c.get("port", 3306)), user=c["username"],
                               password=c.get("password", ""), database=c["database"], connect_timeout=8)
    except pymysql.MySQLError as e:
        raise DiscoveryError(f"could not connect to MySQL: {e}")
    try:
        with conn.cursor() as cur:
            if not table:
                cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s "
                            "AND table_type = 'BASE TABLE' ORDER BY 1", [c["database"]])
                tables = [r[0] for r in cur.fetchall()]
                cur.execute("SHOW VARIABLES LIKE 'binlog_format'")
                row = cur.fetchone()
                fmt = row[1] if row else None
                return {"tables": tables, "binlog_format": fmt,
                        "warning": None if fmt == "ROW" else "binlog_format is not ROW: CDC will not work"}
            cur.execute("SELECT column_name, data_type, column_type, numeric_precision, numeric_scale, datetime_precision "
                        "FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
                        "ORDER BY ordinal_position", [c["database"], table])
            cols = [{"name": n, "type": mysql_type(t.lower(), ct.lower(), p, s, dp)} for n, t, ct, p, s, dp in cur.fetchall()]
            if not cols:
                raise DiscoveryError(f"no table {c['database']}.{table}")
            cur.execute("SELECT column_name FROM information_schema.key_column_usage WHERE table_schema = %s "
                        "AND table_name = %s AND constraint_name = 'PRIMARY' ORDER BY ordinal_position",
                        [c["database"], table])
            return {"columns": cols, "primary_key": [r[0] for r in cur.fetchall()]}
    except pymysql.MySQLError as e:
        raise DiscoveryError(str(e))
    finally:
        conn.close()
