"""The feature-store registry: sources, stores, store columns, features and deployments.

On the node it lives in the `featurelake` database of the PostgreSQL :5433 instance
(bin/postgres.sh creates it). For local development and the tests it can be a SQLite
file: the SQL below is portable, JSON values are stored as text.

    FEATURELAKE_DB=postgresql://root:admin1@host:5433/featurelake
    FEATURELAKE_DB=sqlite:///tmp/featurelake.db
"""
import json
import os
import sqlite3
import threading
from datetime import datetime, timezone

from . import sqlgen

JSON_FIELDS = {
    "sources": ("connection", "columns", "primary_key", "watermark", "materialize"),
    "features": ("spec", "outputs", "sources"),
}
BOOL_FIELDS = {"stores": ("tiering",), "store_columns": ("deprecated",)}
SCHEMA = [
    """CREATE TABLE IF NOT EXISTS sources (
        name TEXT PRIMARY KEY, kind TEXT NOT NULL, format TEXT, description TEXT,
        connection TEXT NOT NULL, columns TEXT NOT NULL, primary_key TEXT, watermark TEXT,
        materialize TEXT, created_at TEXT, updated_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS stores (
        name TEXT PRIMARY KEY, database TEXT NOT NULL, key_column TEXT NOT NULL,
        key_type TEXT NOT NULL, buckets INTEGER NOT NULL, tiering INTEGER NOT NULL,
        freshness TEXT, description TEXT, created_at TEXT, updated_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS store_columns (
        store TEXT NOT NULL, name TEXT NOT NULL, type TEXT NOT NULL, role TEXT NOT NULL,
        owner_feature TEXT, description TEXT, deprecated INTEGER NOT NULL, position INTEGER NOT NULL,
        PRIMARY KEY (store, name))""",
    """CREATE TABLE IF NOT EXISTS features (
        store TEXT NOT NULL, name TEXT NOT NULL, mode TEXT NOT NULL, spec TEXT, sql TEXT,
        outputs TEXT NOT NULL, sources TEXT NOT NULL, last_updated TEXT NOT NULL,
        description TEXT, version INTEGER NOT NULL, desired_state TEXT NOT NULL,
        created_at TEXT, updated_at TEXT, PRIMARY KEY (store, name))""",
    """CREATE TABLE IF NOT EXISTS deployments (
        id {serial}, job_name TEXT NOT NULL, kind TEXT NOT NULL, ref TEXT NOT NULL,
        version INTEGER, script TEXT, job_id TEXT, state TEXT, error TEXT, savepoint TEXT,
        checkpoint TEXT, started_at TEXT, updated_at TEXT)""",
    "CREATE INDEX IF NOT EXISTS deployments_job ON deployments (job_name, id)",
]


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class NotFound(KeyError):
    pass


class Conflict(ValueError):
    pass


class Registry:
    def __init__(self, url=None):
        url = url or os.environ.get("FEATURELAKE_DB", "sqlite:///" + os.path.expanduser("~/featurelake.db"))
        self.url, self.lock = url, threading.RLock()
        if url.startswith("sqlite:///"):
            # sqlite:////abs/path.db, sqlite:///relative.db, sqlite:///:memory:
            self.dialect, path = "sqlite", url[len("sqlite:///"):]
            self.conn = sqlite3.connect(path or ":memory:", check_same_thread=False)
        elif url.startswith(("postgresql://", "postgres://")):
            import psycopg2   # only needed on the node
            self.dialect, self._pg = "postgres", psycopg2
            self.conn = psycopg2.connect(url)
            self.conn.autocommit = True
        else:
            raise ValueError(f"FEATURELAKE_DB must be sqlite:///path or postgresql://..., not {url}")
        serial = "INTEGER PRIMARY KEY AUTOINCREMENT" if self.dialect == "sqlite" else "SERIAL PRIMARY KEY"
        for stmt in SCHEMA:
            self.execute(stmt.replace("{serial}", serial))

    # ── low level ────────────────────────────────────────────────────────────

    def execute(self, sql, params=()):
        if self.dialect == "sqlite":
            sql = sql.replace("%s", "?")
        with self.lock:
            for attempt in (1, 2):
                try:
                    cur = self.conn.cursor()
                    cur.execute(sql, params)
                    rows = cur.fetchall() if cur.description else []
                    cols = [d[0] for d in cur.description] if cur.description else []
                    if self.dialect == "sqlite":
                        self.conn.commit()
                    return [dict(zip(cols, r)) for r in rows]
                except Exception as e:
                    # A PostgreSQL restart drops the connection: reconnect once.
                    if self.dialect == "postgres" and attempt == 1 and \
                            isinstance(e, (self._pg.InterfaceError, self._pg.OperationalError)):
                        self.conn = self._pg.connect(self.url)
                        self.conn.autocommit = True
                        continue
                    raise

    @staticmethod
    def _decode(table, row):
        for f in JSON_FIELDS.get(table, ()):
            if f in row:
                row[f] = json.loads(row[f]) if row[f] else None
        for f in BOOL_FIELDS.get(table, ()):
            if f in row:
                row[f] = bool(row[f])
        return row

    def _rows(self, table, sql, params=()):
        return [self._decode(table, r) for r in self.execute(sql, params)]

    def _put(self, table, row, keys):
        row = dict(row)
        for f in JSON_FIELDS.get(table, ()):
            if f in row:
                row[f] = json.dumps(row[f]) if row[f] is not None else None
        for f in BOOL_FIELDS.get(table, ()):
            if f in row:
                row[f] = 1 if row[f] else 0
        cols = list(row)
        where = " AND ".join(f"{k} = %s" for k in keys)
        exists = self.execute(f"SELECT 1 AS x FROM {table} WHERE {where}", [row[k] for k in keys])
        if exists:
            sets = ", ".join(f"{c} = %s" for c in cols if c not in keys)
            self.execute(f"UPDATE {table} SET {sets} WHERE {where}",
                         [row[c] for c in cols if c not in keys] + [row[k] for k in keys])
        else:
            self.execute(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                         [row[c] for c in cols])

    # ── sources ──────────────────────────────────────────────────────────────

    def sources(self):
        return self._rows("sources", "SELECT * FROM sources ORDER BY name")

    def source(self, name):
        rows = self._rows("sources", "SELECT * FROM sources WHERE name = %s", [name])
        if not rows:
            raise NotFound(f"no source {name}")
        return rows[0]

    def save_source(self, src, create=False):
        sqlgen.check_ident(src.get("name"), "source name")
        if src.get("kind") not in sqlgen.KINDS:
            raise sqlgen.DefinitionError(f"source kind must be one of {', '.join(sqlgen.KINDS)}")
        if src["kind"] == "kafka" and (src.get("format") or "json") not in ("json", "avro"):
            raise sqlgen.DefinitionError("Kafka format must be json or avro")
        for c in src.get("columns") or []:
            sqlgen.check_ident(c.get("name"), "column name")
            sqlgen.check_type(c.get("type", ""), c.get("name"))
        old = None
        try:
            old = self.source(src["name"])
        except NotFound:
            pass
        if create and old:
            raise Conflict(f"source {src['name']} already exists")
        row = {k: src.get(k) for k in ("name", "kind", "format", "description", "primary_key", "watermark", "materialize")}
        row["connection"] = src.get("connection") or {}
        row["columns"] = src.get("columns") or []
        if row["kind"] != "kafka":
            row["format"] = None
        if row["materialize"]:
            m = row["materialize"]
            m.setdefault("table", src["name"])
            m.setdefault("buckets", 4)
            sqlgen.check_ident(m.get("database"), "materialize database")
            if not m.get("runtime"):
                m.pop("runtime", None)
            sqlgen.runtime_sets(m.get("runtime"), ingest=True)      # validates it
        row["created_at"] = (old or {}).get("created_at") or now()
        row["updated_at"] = now()
        self._put("sources", row, ["name"])
        return self.source(src["name"])

    def delete_source(self, name):
        users = [f"{f['store']}.{f['name']}" for f in self.features() if name in sqlgen.feature_sources(f)]
        if users:
            raise Conflict(f"source {name} is read by: {', '.join(users)}")
        self.execute("DELETE FROM sources WHERE name = %s", [name])

    # ── stores ───────────────────────────────────────────────────────────────

    def stores(self):
        out = self._rows("stores", "SELECT * FROM stores ORDER BY name")
        for s in out:
            s["columns"] = self.columns(s["name"])
        return out

    def store(self, name):
        rows = self._rows("stores", "SELECT * FROM stores WHERE name = %s", [name])
        if not rows:
            raise NotFound(f"no store {name}")
        s = rows[0]
        s["columns"] = self.columns(name)
        return s

    def save_store(self, st, create=False):
        sqlgen.check_ident(st.get("name"), "store name")
        sqlgen.check_ident(st.get("database"), "store database")
        sqlgen.check_ident(st.get("key_column"), "key column")
        sqlgen.check_type(st.get("key_type") or "STRING", "key")
        old = None
        try:
            old = self.store(st["name"])
        except NotFound:
            pass
        if create and old:
            raise Conflict(f"store {st['name']} already exists")
        if old and (old["key_column"] != st["key_column"] or old["database"] != st["database"]):
            raise Conflict("the key column and database of a store cannot change: create a new store")
        row = {"name": st["name"], "database": st["database"], "key_column": st["key_column"],
               "key_type": (st.get("key_type") or "STRING").upper(), "buckets": int(st.get("buckets") or 4),
               "tiering": bool(st.get("tiering")), "freshness": st.get("freshness") or "30s",
               "description": st.get("description"),
               "created_at": (old or {}).get("created_at") or now(), "updated_at": now()}
        self._put("stores", row, ["name"])
        for c in st.get("dimensions") or []:   # declared up front, owned by no feature yet
            self.add_column(st["name"], {**c, "role": "dimension"}, None)
        return self.store(st["name"])

    def delete_store(self, name):
        if self.features(name):
            raise Conflict(f"store {name} still has features: delete them first")
        self.execute("DELETE FROM store_columns WHERE store = %s", [name])
        self.execute("DELETE FROM stores WHERE name = %s", [name])

    def columns(self, store):
        return self._rows("store_columns", "SELECT * FROM store_columns WHERE store = %s ORDER BY position", [store])

    def add_column(self, store, col, owner):
        name = sqlgen.check_ident(col["name"], "column name")
        st = self._rows("stores", "SELECT * FROM stores WHERE name = %s", [store])
        if not st:
            raise NotFound(f"no store {store}")
        if name in (st[0]["key_column"], sqlgen.LAST_UPDATED):
            raise Conflict(f"{name} is reserved in store {store}")
        existing = {c["name"]: c for c in self.columns(store)}
        if name in existing:
            c = existing[name]
            if c["owner_feature"] and owner and c["owner_feature"] != owner and not c["deprecated"]:
                raise Conflict(f"column {name} of {store} is written by feature {c['owner_feature']}")
            if c["type"].upper() != sqlgen.check_type(col["type"], name).upper():
                raise Conflict(f"column {name} of {store} is {c['type']}: a Fluss column cannot change type")
            self._put("store_columns", {**c, "owner_feature": owner or c["owner_feature"], "deprecated": False,
                                        "role": col.get("role") or c["role"],
                                        "description": col.get("description") or c["description"]}, ["store", "name"])
            return False
        pos = len(existing)
        self._put("store_columns", {"store": store, "name": name, "type": sqlgen.check_type(col["type"], name),
                                    "role": col.get("role", "feature"), "owner_feature": owner,
                                    "description": col.get("description"), "deprecated": False, "position": pos},
                  ["store", "name"])
        return True

    # ── features ─────────────────────────────────────────────────────────────

    def features(self, store=None):
        if store:
            return self._rows("features", "SELECT * FROM features WHERE store = %s ORDER BY created_at, name", [store])
        return self._rows("features", "SELECT * FROM features ORDER BY store, created_at, name")

    def feature(self, store, name):
        rows = self._rows("features", "SELECT * FROM features WHERE store = %s AND name = %s", [store, name])
        if not rows:
            raise NotFound(f"no feature {name} in store {store}")
        return rows[0]

    def save_feature(self, f, create=False):
        """Save a feature and claim its output columns in the store. Returns (feature,
        added): the columns that are new to the store (an ALTER TABLE each on deploy)."""
        sqlgen.check_ident(f.get("name"), "feature name")
        store = self.store(f.get("store"))
        if f.get("mode") not in ("wizard", "sql"):
            raise sqlgen.DefinitionError("mode must be wizard or sql")
        if f.get("last_updated", "event") not in ("event", "processing", "none"):
            raise sqlgen.DefinitionError("last_updated must be event, processing or none")
        outputs = f.get("outputs") or []
        for o in outputs:
            sqlgen.check_ident(o.get("name"), "output column")
            sqlgen.check_type(o.get("type", ""), o.get("name"))
        old = None
        try:
            old = self.feature(store["name"], f["name"])
        except NotFound:
            pass
        if create and old:
            raise Conflict(f"feature {f['name']} already exists in {store['name']}")
        # Columns: every output must be free or already this feature's.
        cols = {c["name"]: c for c in store["columns"]}
        for o in outputs:
            c = cols.get(o["name"])
            if c and c["owner_feature"] and c["owner_feature"] != f["name"] and not c["deprecated"]:
                raise Conflict(f"column {o['name']} is written by feature {c['owner_feature']}")
        sources = sqlgen.feature_sources(f)
        for s in sources:
            self.source(s)
        changed = old is None or any(old.get(k) != f.get(k) for k in ("mode", "spec", "sql", "outputs", "last_updated")) \
            or old.get("sources") != sources
        row = {"store": store["name"], "name": f["name"], "mode": f["mode"], "spec": f.get("spec"),
               "sql": f.get("sql"), "outputs": outputs, "sources": sources,
               "last_updated": f.get("last_updated", "event"), "description": f.get("description"),
               "version": ((old or {}).get("version") or 0) + (1 if changed else 0),
               "desired_state": (old or {}).get("desired_state") or "stopped",
               "created_at": (old or {}).get("created_at") or now(), "updated_at": now()}
        added = [o["name"] for o in outputs if self.add_column(store["name"], o, f["name"])]
        # Columns this feature no longer writes: deprecated (Fluss cannot drop a column).
        for c in self.columns(store["name"]):
            if c["owner_feature"] == f["name"] and c["name"] not in {o["name"] for o in outputs}:
                self._put("store_columns", {**c, "deprecated": True}, ["store", "name"])
        self._put("features", row, ["store", "name"])
        return self.feature(store["name"], f["name"]), added

    def set_desired(self, store, name, state):
        self.execute("UPDATE features SET desired_state = %s, updated_at = %s WHERE store = %s AND name = %s",
                     [state, now(), store, name])

    def delete_feature(self, store, name):
        self.feature(store, name)
        for c in self.columns(store):
            if c["owner_feature"] == name:
                self._put("store_columns", {**c, "deprecated": True, "owner_feature": None}, ["store", "name"])
        self.execute("DELETE FROM features WHERE store = %s AND name = %s", [store, name])

    # ── deployments ──────────────────────────────────────────────────────────

    def add_deployment(self, d):
        row = {k: d.get(k) for k in ("job_name", "kind", "ref", "version", "script", "job_id", "state", "error", "savepoint")}
        row["started_at"] = row_updated = now()
        row["updated_at"] = row_updated
        self.execute(f"INSERT INTO deployments ({', '.join(row)}) VALUES ({', '.join(['%s'] * len(row))})", list(row.values()))
        return self.latest_deployment(d["job_name"])

    def update_deployment(self, dep_id, **fields):
        fields["updated_at"] = now()
        sets = ", ".join(f"{k} = %s" for k in fields)
        self.execute(f"UPDATE deployments SET {sets} WHERE id = %s", list(fields.values()) + [dep_id])

    def latest_deployment(self, job_name):
        rows = self.execute("SELECT * FROM deployments WHERE job_name = %s ORDER BY id DESC LIMIT 1", [job_name])
        return rows[0] if rows else None

    def deployments(self, job_name, limit=20):
        return self.execute("SELECT id, job_name, kind, ref, version, job_id, state, error, savepoint, checkpoint, "
                            "started_at, updated_at FROM deployments WHERE job_name = %s ORDER BY id DESC LIMIT %s",
                            [job_name, limit])

    # ── export / import ──────────────────────────────────────────────────────

    def export(self):
        strip = lambda d, keys: {k: v for k, v in d.items() if k not in keys}
        return {
            "sources": [strip(s, ("created_at", "updated_at")) for s in self.sources()],
            "stores": [{**strip(s, ("created_at", "updated_at", "columns")),
                        "dimensions": [{"name": c["name"], "type": c["type"], "description": c["description"]}
                                       for c in s["columns"] if c["role"] == "dimension" and not c["owner_feature"]]}
                       for s in self.stores()],
            "features": [strip(f, ("created_at", "updated_at", "version", "desired_state")) for f in self.features()],
        }

    def import_(self, data):
        """Create or update every definition. Returns what changed, per kind."""
        out = {"sources": [], "stores": [], "features": [], "added_columns": {}}
        for s in data.get("sources", []):
            self.save_source(s)
            out["sources"].append(s["name"])
        for s in data.get("stores", []):
            self.save_store(s)
            out["stores"].append(s["name"])
        for f in data.get("features", []):
            feat, added = self.save_feature(f)
            out["features"].append(f"{feat['store']}.{feat['name']}")
            if added:
                out["added_columns"][f"{feat['store']}.{feat['name']}"] = added
        return out
