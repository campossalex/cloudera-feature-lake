import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "sql-editor"))

ENV = {"kafka_bootstrap": "kafka.example:9092", "fluss_bootstrap": "fluss.example:9123",
       "schema_registry_url": "http://sr.example:7788",
       "schema_registry_confluent_url": "http://sr.example:7788/api/v1/confluent"}


def fresh_db_url(name="fl_test"):
    """A registry URL with nothing in it: SQLite in memory, or, when FL_TEST_DB names a
    PostgreSQL server (postgresql://user:pw@host:port), a database `name` dropped and
    created again, so the same tests check the dialect the node uses:

        FL_TEST_DB=postgresql://root:admin1@127.0.0.1:55433 python -m unittest discover -s tests
    """
    server = os.environ.get("FL_TEST_DB", "").rstrip("/")
    if not server:
        return "sqlite:///:memory:"
    import psycopg2
    admin = psycopg2.connect(server + "/postgres")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        cur.execute(f"CREATE DATABASE {name}")
    admin.close()
    return f"{server}/{name}"


def seed():
    with open(os.path.join(ROOT, "seed", "betting.json")) as f:
        text = f.read().replace("${PG_HOST}", "pg.example").replace("${PG_PORT}", "5433")
    return json.loads(text)


def norm(sql):
    """Whitespace- and comment-insensitive form of a statement, for comparisons."""
    sql = re.sub(r"--[^\n]*", "", sql)
    sql = re.sub(r"\s+", " ", sql).strip().rstrip(";").strip()
    sql = re.sub(r"\(\s+", "(", sql)
    sql = re.sub(r"\s+\)", ")", sql)
    return re.sub(r"\bSECONDS\b", "SECOND", sql)
