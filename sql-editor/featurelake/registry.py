"""The feature-store registry: sources, stores, store columns, features and deployments.

On the node it lives in the `featurelake` database of the PostgreSQL :5433 instance
(bin/postgres.sh creates it). For local development and the tests it can be a SQLite
file: the SQL below is portable, JSON values are stored as text.

    FEATURELAKE_DB=postgresql://root:admin1@host:5433/featurelake
    FEATURELAKE_DB=sqlite:///tmp/featurelake.db
"""
import json
import os
import re
import sqlite3
import threading
from datetime import datetime, timezone

from . import expr as fexpr
from . import sqlgen

JSON_FIELDS = {
    "sources": ("connection", "columns", "primary_key", "watermark", "materialize", "tags"),
    "features": ("spec", "outputs", "sources", "tags"),
    "store_columns": ("default_value",),
    "feature_versions": ("definition",),
    "stores": ("expressions",),
    "feature_sets": ("features", "tags"),
}
BOOL_FIELDS = {"stores": ("tiering", "history"), "store_columns": ("deprecated",), "feature_sets": ("strict",)}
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
    # Every definition a feature had: the History tab's versions, diff and restore.
    """CREATE TABLE IF NOT EXISTS feature_versions (
        store TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL, definition TEXT NOT NULL,
        saved_at TEXT, PRIMARY KEY (store, name, version))""",
    # Job alerts the reconciler raised (a job failed, restarted, was lost or came back).
    """CREATE TABLE IF NOT EXISTS alerts (
        id {serial}, at TEXT NOT NULL, level TEXT NOT NULL, job_name TEXT NOT NULL, kind TEXT, ref TEXT,
        state TEXT, message TEXT NOT NULL, sent INTEGER)""",
    # Named lists of store columns that a model consumes, served together.
    """CREATE TABLE IF NOT EXISTS feature_sets (
        name TEXT PRIMARY KEY, description TEXT, owner TEXT, tags TEXT, features TEXT NOT NULL,
        max_staleness INTEGER, strict INTEGER, version INTEGER NOT NULL, created_at TEXT, updated_at TEXT)""",
]
# Columns added after the first release: added in place to an existing registry.
MIGRATIONS = [
    ("stores", "max_staleness", "INTEGER"),      # seconds; the Lookup API marks older rows stale
    ("stores", "owner", "TEXT"),
    ("store_columns", "default_value", "TEXT"),  # JSON literal served when the value is null
    ("features", "tags", "TEXT"),
    ("features", "owner", "TEXT"),
    ("sources", "tags", "TEXT"),
    ("sources", "owner", "TEXT"),
    ("stores", "history", "INTEGER"),            # keep every change in <store>__history (Iceberg)
    ("stores", "profile_days", "INTEGER"),       # the Trend tab's default period
    ("stores", "expressions", "TEXT"),           # on-demand columns computed at lookup time
]
# Columns of a history table; no store column may take these names.
RESERVED = ("last_updated_at", "change_type", "log_offset", "logged_at")
SET_PREFIX = "@set"        # feature_versions rows of feature sets: store = "@set"
TAG = re.compile(r"^[a-z0-9][a-z0-9_-]{0,39}$")
# Output keys that change only how a column is served or checked, not the job.
SERVING_KEYS = ("default", "expect", "description")


def check_tags(tags):
    """A list of short lowercase tags: fraud, responsible-gambling, pii."""
    if tags in (None, ""):
        return []
    if isinstance(tags, str):
        tags = [t for t in re.split(r"[,\s]+", tags) if t]
    if not isinstance(tags, list):
        raise sqlgen.DefinitionError("tags must be a list of words")
    out = []
    for t in tags:
        t = str(t).strip().lower().lstrip("#")
        if not TAG.match(t):
            raise sqlgen.DefinitionError(f"tag {t!r}: use lowercase letters, digits, - and _ (at most 40)")
        if t not in out:
            out.append(t)
    if len(out) > 20:
        raise sqlgen.DefinitionError("at most 20 tags")
    return out


def check_default(value, col_type, name):
    """The value the Lookup API serves for a null column: a literal of the column's type."""
    if value is None or value == "":
        return None
    t = (col_type or "").upper()
    if t.startswith(("INT", "BIGINT", "SMALLINT", "TINYINT")):
        try:
            if isinstance(value, bool) or float(value) != int(float(value)):
                raise ValueError
            return int(float(value))
        except (TypeError, ValueError):
            raise sqlgen.DefinitionError(f"default of {name} must be a whole number ({col_type})")
    if t.startswith(("DOUBLE", "FLOAT", "DECIMAL", "NUMERIC")):
        try:
            if isinstance(value, bool):
                raise ValueError
            return float(value)
        except (TypeError, ValueError):
            raise sqlgen.DefinitionError(f"default of {name} must be a number ({col_type})")
    if t.startswith("BOOLEAN"):
        if isinstance(value, bool):
            return value
        if str(value).lower() in ("true", "false"):
            return str(value).lower() == "true"
        raise sqlgen.DefinitionError(f"default of {name} must be true or false")
    if not isinstance(value, (str, int, float)):
        raise sqlgen.DefinitionError(f"default of {name} must be a single value")
    return str(value)


def check_staleness(v):
    if v in (None, ""):
        return None
    try:
        v = int(v)
    except (TypeError, ValueError):
        raise sqlgen.DefinitionError("max staleness must be a number of seconds")
    if v < 0:
        raise sqlgen.DefinitionError("max staleness cannot be negative")
    return v


def check_profile_days(v, default=None):
    if v in (None, ""):
        return default
    try:
        v = int(v)
    except (TypeError, ValueError):
        raise sqlgen.DefinitionError("days must be a whole number")
    if not 1 <= v <= 365:
        raise sqlgen.DefinitionError("days must be between 1 and 365")
    return v


def pipeline_outputs(outputs):
    """The outputs as the job sees them: serving-only keys (default, expectations) left out,
    so changing them does not make a new version of the job."""
    return [{k: v for k, v in o.items() if k not in SERVING_KEYS} for o in outputs or []]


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
        self._migrate()

    def _migrate(self):
        for table, col, typ in MIGRATIONS:
            if self.dialect == "postgres":
                self.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} {typ}")
            elif col not in {r["name"] for r in self.execute(f"PRAGMA table_info({table})")}:
                self.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")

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
        if src["kind"] == "http":
            from . import httpsource
            httpsource.validate(src)
        old = None
        try:
            old = self.source(src["name"])
        except NotFound:
            pass
        if create and old:
            raise Conflict(f"source {src['name']} already exists")
        row = {k: src.get(k) for k in ("name", "kind", "format", "description", "primary_key", "watermark", "materialize")}
        row["tags"] = check_tags(src.get("tags"))
        row["owner"] = (src.get("owner") or "").strip() or None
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
               "max_staleness": check_staleness(st.get("max_staleness")),
               "owner": (st.get("owner") or "").strip() or None,
               # history: on by default for a tiered store; kept as is when not sent
               "history": bool(st["history"]) if "history" in st else
               bool((old or {}).get("history") if old else st.get("tiering")),
               "profile_days": check_profile_days(st.get("profile_days")) if "profile_days" in st
               else (old or {}).get("profile_days"),
               "created_at": (old or {}).get("created_at") or now(), "updated_at": now()}
        cols = [c["name"] for c in (old or {}).get("columns") or []] + [c["name"] for c in st.get("dimensions") or []]
        try:
            row["expressions"] = fexpr.check_expressions(
                st["expressions"] if "expressions" in st else (old or {}).get("expressions"), cols, st["key_column"])
        except fexpr.ExprError as e:
            raise sqlgen.DefinitionError(str(e))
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
        if name in (st[0]["key_column"],) + RESERVED:
            raise Conflict(f"{name} is reserved in store {store}")
        if name in {e["name"] for e in st[0].get("expressions") or []}:
            raise Conflict(f"{name} is an expression column of store {store}")
        existing = {c["name"]: c for c in self.columns(store)}
        if name in existing:
            c = existing[name]
            if c["owner_feature"] and owner and c["owner_feature"] != owner and not c["deprecated"]:
                raise Conflict(f"column {name} of {store} is written by feature {c['owner_feature']}")
            if c["type"].upper() != sqlgen.check_type(col["type"], name).upper():
                raise Conflict(f"column {name} of {store} is {c['type']}: a Fluss column cannot change type")
            dflt = check_default(col.get("default"), c["type"], name)     # the writer's current default
            self._put("store_columns", {**c, "owner_feature": owner or c["owner_feature"], "deprecated": False,
                                        "role": col.get("role") or c["role"],
                                        "description": col.get("description") or c["description"],
                                        "default_value": dflt}, ["store", "name"])
            return False
        pos = len(existing)
        self._put("store_columns", {"store": store, "name": name, "type": sqlgen.check_type(col["type"], name),
                                    "role": col.get("role", "feature"), "owner_feature": owner,
                                    "description": col.get("description"), "deprecated": False, "position": pos,
                                    "default_value": check_default(col.get("default"), col["type"], name)},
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
            if o.get("default") in ("", None):
                o.pop("default", None)
            else:
                o["default"] = check_default(o["default"], o.get("type"), o["name"])
        tags = check_tags(f.get("tags"))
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
        group = sqlgen.job_group(f)
        if group:
            sqlgen.check_group(f, [m for m in self.group_members(store["name"], group) if m["name"] != f["name"]])
        changed = old is None or any(old.get(k) != f.get(k) for k in ("mode", "spec", "sql", "last_updated")) \
            or pipeline_outputs(old.get("outputs")) != pipeline_outputs(outputs) or old.get("sources") != sources
        row = {"store": store["name"], "name": f["name"], "mode": f["mode"], "spec": f.get("spec"),
               "sql": f.get("sql"), "outputs": outputs, "sources": sources,
               "last_updated": f.get("last_updated", "event"), "description": f.get("description"),
               "tags": tags, "owner": (f.get("owner") or "").strip() or None,
               "version": ((old or {}).get("version") or 0) + (1 if changed else 0),
               "desired_state": (old or {}).get("desired_state") or "stopped",
               "created_at": (old or {}).get("created_at") or now(), "updated_at": now()}
        added = [o["name"] for o in outputs if self.add_column(store["name"], o, f["name"])]
        # Columns this feature no longer writes: deprecated (Fluss cannot drop a column).
        for c in self.columns(store["name"]):
            if c["owner_feature"] == f["name"] and c["name"] not in {o["name"] for o in outputs}:
                self._put("store_columns", {**c, "deprecated": True}, ["store", "name"])
        self._put("features", row, ["store", "name"])
        # The current version's row follows metadata edits (description, tags, defaults);
        # a job change starts a new row.
        had = self.execute("SELECT saved_at FROM feature_versions WHERE store = %s AND name = %s AND version = %s",
                           [store["name"], f["name"], row["version"]])
        self._put("feature_versions", {"store": store["name"], "name": f["name"], "version": row["version"],
                                       "definition": self.definition(row),
                                       "saved_at": had[0]["saved_at"] if had and not changed else now()},
                  ["store", "name", "version"])
        return self.feature(store["name"], f["name"]), added

    VERSIONED = ("mode", "spec", "sql", "outputs", "sources", "last_updated", "description", "tags", "owner")

    def definition(self, f):
        return {k: f.get(k) for k in self.VERSIONED}

    def feature_versions(self, store, name):
        """Every version of a feature's definition, newest first. A feature saved before
        versions were kept gets its current definition as its current version."""
        f = self.feature(store, name)
        rows = self._rows("feature_versions", "SELECT * FROM feature_versions WHERE store = %s AND name = %s "
                          "ORDER BY version DESC", [store, name])
        if not rows or rows[0]["version"] < f["version"]:
            self._put("feature_versions", {"store": store, "name": name, "version": f["version"],
                                           "definition": self.definition(f), "saved_at": f.get("updated_at") or now()},
                      ["store", "name", "version"])
            return self.feature_versions(store, name)
        return rows

    def group_members(self, store, group):
        """The features of a store that declare job group `group`, by name."""
        return sorted((f for f in self.features(store) if sqlgen.job_group(f) == group), key=lambda f: f["name"])

    def set_desired(self, store, name, state):
        self.execute("UPDATE features SET desired_state = %s, updated_at = %s WHERE store = %s AND name = %s",
                     [state, now(), store, name])

    def delete_feature(self, store, name):
        self.feature(store, name)
        for c in self.columns(store):
            if c["owner_feature"] == name:
                self._put("store_columns", {**c, "deprecated": True, "owner_feature": None}, ["store", "name"])
        self.execute("DELETE FROM features WHERE store = %s AND name = %s", [store, name])
        self.execute("DELETE FROM feature_versions WHERE store = %s AND name = %s", [store, name])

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

    # ── alerts ───────────────────────────────────────────────────────────────

    def add_alert(self, a):
        row = {"at": now(), **{k: a.get(k) for k in ("level", "job_name", "kind", "ref", "state", "message", "sent")}}
        row["sent"] = 1 if row["sent"] else 0
        self.execute(f"INSERT INTO alerts ({', '.join(row)}) VALUES ({', '.join(['%s'] * len(row))})", list(row.values()))
        # keep the last 500
        self.execute("DELETE FROM alerts WHERE id NOT IN (SELECT id FROM alerts ORDER BY id DESC LIMIT 500)")

    def alerts(self, limit=50):
        rows = self.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT %s", [limit])
        for r in rows:
            r["sent"] = bool(r["sent"])
        return rows

    # ── feature sets ─────────────────────────────────────────────────────────

    def feature_sets(self):
        return self._rows("feature_sets", "SELECT * FROM feature_sets ORDER BY name")

    def feature_set(self, name):
        rows = self._rows("feature_sets", "SELECT * FROM feature_sets WHERE name = %s", [name])
        if not rows:
            raise NotFound(f"no feature set {name}")
        return rows[0]

    def check_feature_refs(self, refs):
        """["store.column", ...]: every one a served column or an expression of its store."""
        if not isinstance(refs, list) or not refs:
            raise sqlgen.DefinitionError("pick at least one feature (store.column)")
        out = []
        for r in refs:
            if not isinstance(r, str) or r.count(".") != 1:
                raise sqlgen.DefinitionError(f"{r!r}: write store.column")
            s, c = r.split(".")
            st = self.store(s)
            have = {x["name"] for x in st["columns"] if not x["deprecated"]} | \
                {e["name"] for e in st.get("expressions") or []}
            if c not in have:
                raise sqlgen.DefinitionError(f"store {s} has no column {c}")
            if r not in out:
                out.append(r)
        return out

    def save_feature_set(self, fs, create=False):
        sqlgen.check_ident(fs.get("name"), "feature set name")
        old = None
        try:
            old = self.feature_set(fs["name"])
        except NotFound:
            pass
        if create and old:
            raise Conflict(f"feature set {fs['name']} already exists")
        row = {"name": fs["name"], "description": fs.get("description"), "owner": (fs.get("owner") or "").strip() or None,
               "tags": check_tags(fs.get("tags")), "features": self.check_feature_refs(fs.get("features")),
               "max_staleness": check_staleness(fs.get("max_staleness")), "strict": bool(fs.get("strict")),
               "created_at": (old or {}).get("created_at") or now(), "updated_at": now()}
        changed = old is None or any(old.get(k) != row[k] for k in ("features", "max_staleness", "strict"))
        row["version"] = ((old or {}).get("version") or 0) + (1 if changed else 0)
        self._put("feature_sets", row, ["name"])
        had = self.execute("SELECT saved_at FROM feature_versions WHERE store = %s AND name = %s AND version = %s",
                           [SET_PREFIX, row["name"], row["version"]])
        self._put("feature_versions", {"store": SET_PREFIX, "name": row["name"], "version": row["version"],
                                       "definition": {k: row[k] for k in ("features", "max_staleness", "strict",
                                                                          "description", "owner", "tags")},
                                       "saved_at": had[0]["saved_at"] if had and not changed else now()},
                  ["store", "name", "version"])
        return self.feature_set(row["name"])

    def feature_set_versions(self, name):
        self.feature_set(name)
        return self._rows("feature_versions", "SELECT * FROM feature_versions WHERE store = %s AND name = %s "
                          "ORDER BY version DESC", [SET_PREFIX, name])

    def delete_feature_set(self, name):
        self.feature_set(name)
        self.execute("DELETE FROM feature_sets WHERE name = %s", [name])
        self.execute("DELETE FROM feature_versions WHERE store = %s AND name = %s", [SET_PREFIX, name])

    # ── export / import ──────────────────────────────────────────────────────

    def export(self):
        strip = lambda d, keys: {k: v for k, v in d.items() if k not in keys}
        return {
            "sources": [strip(s, ("created_at", "updated_at")) for s in self.sources()],
            "stores": [{**strip(s, ("created_at", "updated_at", "columns")),
                        "dimensions": [{"name": c["name"], "type": c["type"], "description": c["description"],
                                        **({"default": c["default_value"]} if c.get("default_value") is not None else {})}
                                       for c in s["columns"] if c["role"] == "dimension" and not c["owner_feature"]]}
                       for s in self.stores()],
            "features": [strip(f, ("created_at", "updated_at", "version", "desired_state")) for f in self.features()],
            "feature_sets": [strip(f, ("created_at", "updated_at", "version")) for f in self.feature_sets()],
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
        out["feature_sets"] = []
        for fs in data.get("feature_sets", []):
            self.save_feature_set(fs)
            out["feature_sets"].append(fs["name"])
        return out
