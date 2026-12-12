"""Feature lookup API: every feature store in the registry, served by key.

    GET  /v1/stores                       the stores, their key and columns
    GET  /v1/stores/<store>               one store
    GET  /v1/stores/<store>/<key>         the row of one key   (404 if the key has none)
    POST /v1/stores/<store>/lookup        {"keys": [...]} -> one result per key, in order
    GET  /v1/stores/<store>/stats         the last 5 minutes of lookups: rate, found %,
                                          freshness, defaults served, checks broken
    GET  /v1/sets                         the feature sets: named lists of store columns
    GET  /v1/sets/<set>/<key>             a set's columns for one key, from every store it reads
    POST /v1/sets/<set>/lookup            {"keys": [...]} -> one result per key
    GET  /health

With FEATURE_API_KEY set, every route but /health needs the header X-API-Key: <key>.

Serving rules, set in the registry and overridable per request (like Chalk's max_staleness):
  - a column with a default serves it when its value is null, or when the key has no row;
    the result lists those columns in "defaulted"
  - a store's max staleness (seconds) marks a row older than it "stale": true;
    ?max_staleness=30s (GET) or "max_staleness" (batch body) overrides it for one request
  - ?strict=1 / "strict": true serves defaults (or null) instead of stale values
The row's age is its last_updated_at: the last write by any feature of the store.

On-demand features: a store's expression columns (featurelake/expr.py) are computed per
lookup from the row's values (after defaults) and the request's parameters: any query
parameter but max_staleness and strict (?stake=120), or "params" in a batch body.

Served log: with SERVED_LOG_TOPIC set, every answer (store or set, key, values, defaulted,
stale) is also sent to that Kafka topic, fire and forget. Registered as a source and
materialized with tiering, it lands in Iceberg: what each model was actually served.

A lookup is a primary-key point read of the store's Fluss table (pyfluss), the same read
the Flink scoring job's temporal join does: no copy, no lag. Store definitions come from
the registry the SQL editor app keeps (FEATURELAKE_DB); a store created there is served
here within REFRESH_S seconds, without a restart.

    FEATURELAKE_DB=postgresql://... FLUSS_BOOTSTRAP=host:9123 PORT=9052 python app.py
"""
import asyncio
import collections
import datetime
import decimal
import os
import re
import sys
import threading
import time

from flask import Flask, jsonify, request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sql-editor"))   # featurelake.registry

from featurelake import expr as fexpr  # noqa: E402
from featurelake.registry import NotFound, Registry  # noqa: E402

FLUSS_BOOTSTRAP = os.environ.get("FLUSS_BOOTSTRAP", "localhost:9123")
PORT = int(os.environ.get("PORT", "9052"))
REFRESH_S = int(os.environ.get("REFRESH_S", "15"))
TIMEOUT_S = float(os.environ.get("LOOKUP_TIMEOUT_S", "5"))
MAX_BATCH = 500
API_KEY = os.environ.get("FEATURE_API_KEY", "").strip()
STATS_WINDOW_S = 300
SERVED_LOG_TOPIC = os.environ.get("SERVED_LOG_TOPIC", "").strip()
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
RESERVED_ARGS = {"max_staleness", "strict", "api_key"}

app = Flask(__name__)
app.json.sort_keys = False
registry = Registry()


# ── store definitions, refreshed from the registry ───────────────────────────

_stores = {"at": 0.0, "by_name": {}, "sets": {}}
_stores_lock = threading.Lock()


def stores():
    with _stores_lock:
        if time.time() - _stores["at"] > REFRESH_S:
            by_name = {}
            feats = {}
            for f in registry.features():
                feats.setdefault(f["store"], {})[f["name"]] = f
            for s in registry.stores():
                s["serving_columns"] = [c["name"] for c in s["columns"] if not c["deprecated"]]
                s["defaults"] = {c["name"]: c["default_value"] for c in s["columns"]
                                 if not c["deprecated"] and c.get("default_value") is not None}
                s["features"] = feats.get(s["name"], {})
                s["expects"] = {o["name"]: o["expect"] for f in s["features"].values()
                                for o in f.get("outputs") or [] if o.get("expect")}
                s["signature"] = (s["database"], s["key_column"], tuple(s["serving_columns"]))
                s["computed"] = []
                for e in s.get("expressions") or []:
                    try:
                        s["computed"].append((e, fexpr.parse(e["expr"])))
                    except fexpr.ExprError as err:
                        print(f"[feature-api] {s['name']}.{e['name']}: {err}", flush=True)
                by_name[s["name"]] = s
            sets = {fs["name"]: fs for fs in registry.feature_sets()}
            _stores.update(at=time.time(), by_name=by_name, sets=sets)
        return _stores["by_name"]


def feature_set(name):
    stores()
    fs = _stores["sets"].get(name)
    if not fs:
        _stores["at"] = 0
        stores()
        fs = _stores["sets"].get(name)
    if not fs:
        raise NotFound(name)
    return fs


def store(name):
    s = stores().get(name)
    if not s:
        _stores["at"] = 0                 # created a moment ago? read the registry again
        s = stores().get(name)
    if not s:
        raise NotFound(name)
    return s


def describe(s):
    """The store as a catalog entry: every served column, with the feature that writes it,
    its description, default, tags and owner."""
    def col(c):
        f = s["features"].get(c["owner_feature"]) or {}
        out = {"name": c["name"], "type": c["type"], "role": c["role"], "feature": c["owner_feature"],
               "description": c["description"] or f.get("description")}
        if c.get("default_value") is not None:
            out["default"] = c["default_value"]
        if f.get("tags"):
            out["tags"] = f["tags"]
        if f.get("owner"):
            out["owner"] = f["owner"]
        return out
    return {"name": s["name"], "table": f"fluss.{s['database']}.{s['name']}",
            "key": {"name": s["key_column"], "type": s["key_type"]},
            "columns": [col(c) for c in s["columns"] if not c["deprecated"]]
            + [{"name": e["name"], "type": e["type"], "role": "expression", "expr": e["expr"],
                "description": e.get("description"),
                "params": [n for n in fexpr.names(t) if n not in s["serving_columns"]]} for e, t in s["computed"]]
            + [{"name": "last_updated_at", "type": "TIMESTAMP(3)", "role": "system"}],
            "description": s.get("description"), "owner": s.get("owner"),
            "max_staleness": s.get("max_staleness")}


# ── Fluss: one connection, a pool of lookupers per store ─────────────────────
# pyfluss is async; Flask is not. A dedicated event loop runs in a daemon thread and each
# request submits its lookup there (the pattern of inference_service/app.py).

_loop = asyncio.new_event_loop()
threading.Thread(target=_loop.run_forever, daemon=True, name="fluss-loop").start()
_fluss = {"conn": None, "error": None, "lookupers": {}}


def fluss_module():
    try:
        import fluss
        return fluss
    except ImportError as e:
        _fluss["error"] = f"pyfluss is not installed: {e}"
        return None


# The client holds each lookup up to this long for others to share its request (Fluss's
# default is 100 ms, built for Flink's throughput). 0: each lookup is sent at once, with any
# that arrived together. Needs the pyfluss of bin/pyfluss/ (its queue does not spin at 0);
# PyPI's rejects the setting and keeps its 100 ms.
LOOKUP_BATCH_TIMEOUT_MS = os.environ.get("FLUSS_LOOKUP_BATCH_TIMEOUT_MS", "0")


def fluss_config(fluss, bootstrap, timeout_ms=LOOKUP_BATCH_TIMEOUT_MS):
    """A client config with the lookup batch timeout, if this pyfluss knows the setting."""
    try:
        return fluss.Config({"bootstrap.servers": bootstrap, "lookup.batch-timeout-ms": str(timeout_ms)})
    except Exception as e:   # noqa: BLE001 - pyfluss 1.0.0: "Unknown property"
        print(f"[feature-api] lookup.batch-timeout-ms not supported by this pyfluss ({e}): "
              "lookups wait up to 100 ms each", flush=True)
        return fluss.Config({"bootstrap.servers": bootstrap})


async def _connect():
    fluss = fluss_module()
    if fluss:
        _fluss["conn"] = await fluss.FlussConnection.create(fluss_config(fluss, FLUSS_BOOTSTRAP))
        _fluss["error"] = None


def _connect_forever():
    delay = 2
    while _fluss["conn"] is None:
        if fluss_module() is None:
            return
        try:
            asyncio.run_coroutine_threadsafe(_connect(), _loop).result(timeout=10)
            print(f"[feature-api] connected to Fluss at {FLUSS_BOOTSTRAP}", flush=True)
        except Exception as e:
            _fluss["error"] = f"Fluss not reachable at {FLUSS_BOOTSTRAP}: {e}"
            time.sleep(delay)
            delay = min(delay * 2, 30)


threading.Thread(target=_connect_forever, daemon=True, name="fluss-connect").start()


# pyfluss's client gathers lookups into batches and sends one when 128 are queued or 100 ms
# have passed (lookup_batch_timeout_ms, not settable from Python), and a Lookuper is locked
# for the whole of each lookup. With one lookuper, N keys take N × 100 ms. With a lookuper
# per concurrent lookup, they all go in the same batch: N keys in ~100 ms.
POOL_MAX = int(os.environ.get("LOOKUP_POOL_MAX", "128"))   # = the client's batch size


class LookuperPool:
    """The lookupers of one store: one is taken per lookup and returned after it. New ones
    are made while all are busy, up to POOL_MAX; past that, a lookup waits for one. Used
    only on the event loop thread."""

    def __init__(self, table, signature):
        self.table, self.signature = table, signature
        self.free = asyncio.Queue()
        self.size = 0

    async def lookup(self, key):
        if not self.free.empty():
            lk = self.free.get_nowait()
        elif self.size < POOL_MAX:
            self.size += 1
            lk = self.table.new_lookup().create_lookuper()
        else:
            lk = await self.free.get()
        try:
            return await lk.lookup(key)
        finally:
            self.free.put_nowait(lk)


async def _pool(s):
    """A store's pool, rebuilt when the store's columns change (an added feature)."""
    pool = _fluss["lookupers"].get(s["name"])
    if pool and pool.signature == s["signature"]:
        return pool
    import fluss
    table = await _fluss["conn"].get_table(fluss.TablePath(s["database"], s["name"]))
    pool = _fluss["lookupers"][s["name"]] = LookuperPool(table, s["signature"])
    return pool


def typed_key(s, raw):
    t = s["key_type"].upper()
    try:
        if t.startswith(("INT", "BIGINT", "SMALLINT", "TINYINT")):
            return int(raw)
        if t.startswith(("DOUBLE", "FLOAT")):
            return float(raw)
        if t.startswith("BOOLEAN"):
            return str(raw).lower() in ("1", "true", "yes")
    except ValueError:
        raise ValueError(f"key {raw!r} is not a {t}")
    return str(raw)


def plain(v):
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, bytes):
        return v.hex()
    return v


_DUR = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|min|h|d)?\s*$")


def seconds(v):
    """A max staleness: 30, "30", "30s", "5m", "1h", "1d", or "infinity" (no limit)."""
    if v is None or v == "":
        return None
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        if v < 0:
            raise ValueError("max_staleness cannot be negative")
        return float(v)
    if str(v).strip().lower() in ("inf", "infinity", "none"):
        return float("inf")
    m = _DUR.match(str(v))
    if not m:
        raise ValueError(f"max_staleness {v!r}: use seconds, or 500ms, 30s, 5m, 1h, 1d, infinity")
    return float(m.group(1)) * {"ms": .001, "s": 1, None: 1, "m": 60, "min": 60, "h": 3600, "d": 86400}[m.group(2)]


def compute(s, features, params):
    """The store's expression columns, added to features."""
    if not s.get("computed"):
        return
    env = {**(params or {}), **features}
    for e, tree in s["computed"]:
        try:
            features[e["name"]] = fexpr.cast(fexpr.evaluate(tree, env), e["type"])
        except Exception:   # noqa: BLE001 - a bad value gives null, not a failed lookup
            features[e["name"]] = None
        env[e["name"]] = features[e["name"]]


def result(s, key, row, max_staleness=None, strict=False, params=None):
    """One key's answer. max_staleness: the request's override (seconds), else the store's."""
    limit = max_staleness if max_staleness is not None else s.get("max_staleness")
    defaults = s.get("defaults") or {}
    if not row:
        out = {"store": s["name"], "key": key, "found": False}
        if defaults or s.get("computed"):
            out["features"] = {c: defaults.get(c) for c in s["serving_columns"]}
            compute(s, out["features"], params)
            if defaults:
                out["defaulted"] = [c for c in s["serving_columns"] if c in defaults]
        record(s["name"], False, None, None, out.get("defaulted"), ())
        return out
    row = {k: plain(v) for k, v in dict(row).items()}
    updated = row.pop("last_updated_at", None)
    row.pop(s["key_column"], None)
    age = None
    if updated:
        try:
            ts = datetime.datetime.fromisoformat(str(updated)).replace(tzinfo=datetime.timezone.utc)
            age = round((datetime.datetime.now(datetime.timezone.utc) - ts).total_seconds(), 1)
        except ValueError:
            pass
    features = {c: row.get(c) for c in s["serving_columns"]}
    broken = breaks(s, features)
    stale = None if limit is None or limit == float("inf") or age is None else age > limit
    if limit == float("inf"):
        stale = False
    defaulted = []
    for c in s["serving_columns"]:
        if strict and stale:
            features[c] = defaults.get(c)
            if c in defaults:
                defaulted.append(c)
        elif features[c] is None and c in defaults:
            features[c] = defaults[c]
            defaulted.append(c)
    compute(s, features, params)
    out = {"store": s["name"], "key": key, "found": True, "features": features,
           "last_updated_at": updated, "age_seconds": age}
    if limit is not None:
        out["stale"] = stale
        out["max_staleness"] = None if limit == float("inf") else limit
    if defaulted:
        out["defaulted"] = defaulted
    record(s["name"], True, age, stale, defaulted, broken)
    return out


def breaks(s, features):
    """The columns whose value breaks its feature's checks (not_null, min, max, values)."""
    out = []
    for c, e in (s.get("expects") or {}).items():
        if c not in features:
            continue
        v = features[c]
        if v is None:
            if e.get("not_null"):
                out.append(c)
            continue
        try:
            if ("min" in e and float(v) < e["min"]) or ("max" in e and float(v) > e["max"]):
                out.append(c)
                continue
        except (TypeError, ValueError):
            pass
        if e.get("values") and str(v) not in [str(x) for x in e["values"]]:
            out.append(c)
    return out


# ── live numbers per store, from the lookups themselves ──────────────────────

_stats = collections.defaultdict(collections.deque)
_stats_lock = threading.Lock()


def record(store_name, found, age, stale, defaulted, broken):
    now = time.time()
    with _stats_lock:
        q = _stats[store_name]
        q.append((now, found, age, stale, tuple(defaulted or ()), tuple(broken or ())))
        while q and q[0][0] < now - STATS_WINDOW_S:
            q.popleft()
        while len(q) > 100_000:
            q.popleft()


def stats(s):
    now = time.time()
    with _stats_lock:
        q = [x for x in _stats.get(s["name"], ()) if x[0] >= now - STATS_WINDOW_S]
    n = len(q)
    ages = sorted(x[2] for x in q if x[2] is not None)
    judged = [x[3] for x in q if x[3] is not None]
    span = max(1.0, min(STATS_WINDOW_S, now - q[0][0])) if q else STATS_WINDOW_S
    count = lambda i: dict(collections.Counter(c for x in q for c in x[i]))
    found = [x for x in q if x[1]]
    return {"store": s["name"], "window_seconds": STATS_WINDOW_S, "lookups": n,
            "per_second": round(n / span, 2),
            "found_pct": round(100 * len(found) / n, 1) if n else None,
            "age_p50": ages[len(ages) // 2] if ages else None, "age_max": ages[-1] if ages else None,
            "max_staleness": s.get("max_staleness"),
            "stale_pct": round(100 * sum(judged) / len(judged), 1) if judged else None,
            "defaulted": count(4),
            "checks": {c: {"expect": e, "broken": count(5).get(c, 0), "checked": len(found)}
                       for c, e in (s.get("expects") or {}).items()}}


def lookup_many(s, keys, max_staleness=None, strict=False, params=None):
    if _fluss["conn"] is None:
        raise ConnectionError(_fluss["error"] or "not connected to Fluss yet")

    async def run():
        pool = await _pool(s)
        return await asyncio.gather(*(pool.lookup({s["key_column"]: typed_key(s, k)}) for k in keys))

    try:
        rows = asyncio.run_coroutine_threadsafe(run(), _loop).result(timeout=TIMEOUT_S)
    except Exception:
        _fluss["lookupers"].pop(s["name"], None)   # a dropped/recreated table: rebuild next time
        raise
    return [result(s, k, r, max_staleness, strict, params) for k, r in zip(keys, rows)]


def lookup_set(fs, keys, max_staleness=None, strict=None, params=None, store_keys=None):
    """A feature set for each key: its columns from every store, in the set's order. A
    column name two stores share comes back as store.column. store_keys: {store: key} for a
    store keyed by something else (one key only)."""
    cols = [tuple(r.split(".", 1)) for r in fs["features"]]
    names = collections.Counter(c for _, c in cols)
    label = lambda st, c: c if names[c] == 1 else f"{st}.{c}"
    limit = max_staleness if max_staleness is not None else fs.get("max_staleness")
    strict = fs.get("strict") if strict is None else strict
    per_store = {}
    for st in dict.fromkeys(st for st, _ in cols):
        ks = [store_keys[st]] * len(keys) if store_keys and st in store_keys else keys
        per_store[st] = lookup_many(store(st), ks, limit, bool(strict), params)
    out = []
    for i, k in enumerate(keys):
        r = {"set": fs["name"], "version": fs["version"], "key": k, "features": {}, "found": {}, "defaulted": []}
        for st, c in cols:
            res = per_store[st][i]
            r["features"][label(st, c)] = (res.get("features") or {}).get(c)
            r["found"][st] = res["found"]
            if c in (res.get("defaulted") or []):
                r["defaulted"].append(label(st, c))
            if "stale" in res:
                r.setdefault("stale", {})[st] = res["stale"]
            if res.get("age_seconds") is not None:
                r.setdefault("age_seconds", {})[st] = res["age_seconds"]
        out.append(r)
    return out


# ── served log: what each answer was, to Kafka (and so, to Iceberg) ─────────

_served = {"producer": None, "error": None, "sent": 0, "lock": threading.Lock()}


def served(results, kind, request_params):
    if not SERVED_LOG_TOPIC:
        return
    try:
        with _served["lock"]:
            if _served["producer"] is None:
                import json as _json
                from kafka import KafkaProducer
                _served["producer"] = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP, linger_ms=200, acks=0,
                    value_serializer=lambda v: _json.dumps(v, default=str).encode())
        at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        for r in results:
            stale = r.get("stale")
            _served["producer"].send(SERVED_LOG_TOPIC, {
                "served_at": at, "kind": kind, "name": r.get("set") or r.get("store"), "version": r.get("version"),
                "lookup_key": str(r.get("key")),
                "found": all(r["found"].values()) if isinstance(r.get("found"), dict) else bool(r.get("found")),
                "stale": any(stale.values()) if isinstance(stale, dict) else bool(stale),
                "features": json_text(r.get("features")), "defaulted": ",".join(r.get("defaulted") or []),
                "params": json_text(request_params) if request_params else None})
        _served["sent"] += len(results)
    except Exception as e:   # noqa: BLE001 - logging never fails a lookup
        _served["error"] = str(e)


def json_text(v):
    import json as _json
    return _json.dumps(v, default=str, sort_keys=True)


def request_params(source):
    """Request parameters for expressions: numbers as numbers."""
    out = {}
    for k, v in (source or {}).items():
        if k in RESERVED_ARGS or k.startswith("key."):
            continue
        if isinstance(v, str):
            try:
                v = int(v) if re.fullmatch(r"-?\d+", v) else float(v) if re.fullmatch(r"-?\d*\.\d+(e-?\d+)?", v) else v
            except ValueError:
                pass
        out[k] = v
    return out


# ── routes ───────────────────────────────────────────────────────────────────

def error(msg, status):
    return jsonify({"error": msg}), status


@app.before_request
def require_key():
    if API_KEY and request.path != "/health" and \
            request.headers.get("X-API-Key", request.args.get("api_key", "")) != API_KEY:
        return error("missing or wrong API key: send the header X-API-Key", 401)


@app.get("/health")
def health():
    return jsonify({"fluss": "connected" if _fluss["conn"] else "down", "error": _fluss["error"],
                    "stores": len(stores()), "sets": len(_stores["sets"]),
                    "served_log": {"topic": SERVED_LOG_TOPIC, "sent": _served["sent"], "error": _served["error"]}
                    if SERVED_LOG_TOPIC else None}), 200 if _fluss["conn"] else 503


@app.get("/")
@app.get("/v1/stores")
def list_stores():
    return jsonify({"stores": [describe(s) for s in stores().values()]})


@app.get("/v1/stores/<name>")
def get_store(name):
    try:
        return jsonify(describe(store(name)))
    except NotFound:
        return error(f"no store {name}", 404)


@app.get("/v1/stores/<name>/stats")
def get_stats(name):
    try:
        return jsonify(stats(store(name)))
    except NotFound:
        return error(f"no store {name}", 404)


@app.get("/v1/stores/<name>/<path:key>")
def get_key(name, key):
    t0 = time.time()
    try:
        s = store(name)
        params = request_params(request.args)
        out = lookup_many(s, [key], seconds(request.args.get("max_staleness")),
                          request.args.get("strict", "").lower() in ("1", "true", "yes"), params)[0]
        served([out], "store", params)
    except NotFound:
        return error(f"no store {name}", 404)
    except ValueError as e:
        return error(str(e), 400)
    except Exception as e:
        return error(f"lookup failed: {e}", 503)
    out["lookup_ms"] = round((time.time() - t0) * 1000, 2)
    return jsonify(out), 200 if out["found"] else 404


@app.post("/v1/stores/<name>/lookup")
def batch(name):
    body = request.get_json(silent=True) or {}
    keys = body.get("keys")
    if not isinstance(keys, list) or not keys:
        return error('body must be {"keys": [...]}', 400)
    if len(keys) > MAX_BATCH:
        return error(f"at most {MAX_BATCH} keys per request", 400)
    t0 = time.time()
    try:
        params = request_params(body.get("params"))
        results = lookup_many(store(name), [str(k) for k in keys], seconds(body.get("max_staleness")),
                              bool(body.get("strict")), params)
        served(results, "store", params)
    except NotFound:
        return error(f"no store {name}", 404)
    except ValueError as e:
        return error(str(e), 400)
    except Exception as e:
        return error(f"lookup failed: {e}", 503)
    return jsonify({"results": results, "lookup_ms": round((time.time() - t0) * 1000, 2)})


def describe_set(fs):
    return {"name": fs["name"], "version": fs["version"], "description": fs.get("description"),
            "owner": fs.get("owner"), "tags": fs.get("tags") or [], "features": fs["features"],
            "max_staleness": fs.get("max_staleness"), "strict": bool(fs.get("strict"))}


@app.get("/v1/sets")
def list_sets():
    stores()
    return jsonify({"sets": [describe_set(fs) for fs in _stores["sets"].values()]})


@app.get("/v1/sets/<name>")
def get_set(name):
    try:
        return jsonify(describe_set(feature_set(name)))
    except NotFound:
        return error(f"no feature set {name}", 404)


def _strict_arg(v):
    return None if v in (None, "") else str(v).lower() in ("1", "true", "yes")


@app.get("/v1/sets/<name>/<path:key>")
def get_set_key(name, key):
    t0 = time.time()
    try:
        fs = feature_set(name)
        params = request_params(request.args)
        store_keys = {k[4:]: v for k, v in request.args.items() if k.startswith("key.")}
        out = lookup_set(fs, [key], seconds(request.args.get("max_staleness")),
                         _strict_arg(request.args.get("strict")), params, store_keys)[0]
        served([out], "set", params)
    except NotFound as e:
        return error(f"no feature set or store {str(e).strip(chr(39))}", 404)
    except ValueError as e:
        return error(str(e), 400)
    except Exception as e:
        return error(f"lookup failed: {e}", 503)
    out["lookup_ms"] = round((time.time() - t0) * 1000, 2)
    return jsonify(out), 200 if any(out["found"].values()) else 404


@app.post("/v1/sets/<name>/lookup")
def batch_set(name):
    body = request.get_json(silent=True) or {}
    keys = body.get("keys")
    if not isinstance(keys, list) or not keys:
        return error('body must be {"keys": [...]}', 400)
    if len(keys) > MAX_BATCH:
        return error(f"at most {MAX_BATCH} keys per request", 400)
    t0 = time.time()
    try:
        params = request_params(body.get("params"))
        results = lookup_set(feature_set(name), [str(k) for k in keys], seconds(body.get("max_staleness")),
                             _strict_arg(body.get("strict")), params)
        served(results, "set", params)
    except NotFound as e:
        return error(f"no feature set or store {str(e).strip(chr(39))}", 404)
    except ValueError as e:
        return error(str(e), 400)
    except Exception as e:
        return error(f"lookup failed: {e}", 503)
    return jsonify({"results": results, "lookup_ms": round((time.time() - t0) * 1000, 2)})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
