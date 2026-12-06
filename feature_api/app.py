"""Feature lookup API: every feature store in the registry, served by key.

    GET  /v1/stores                       the stores, their key and columns
    GET  /v1/stores/<store>               one store
    GET  /v1/stores/<store>/<key>         the row of one key   (404 if the key has none)
    POST /v1/stores/<store>/lookup        {"keys": [...]} -> one result per key, in order
    GET  /health

A lookup is a primary-key point read of the store's Fluss table (pyfluss), the same read
the Flink scoring job's temporal join does: no copy, no lag. Store definitions come from
the registry the SQL editor app keeps (FEATURELAKE_DB); a store created there is served
here within REFRESH_S seconds, without a restart.

    FEATURELAKE_DB=postgresql://... FLUSS_BOOTSTRAP=host:9123 PORT=9052 python app.py
"""
import asyncio
import datetime
import decimal
import os
import sys
import threading
import time

from flask import Flask, jsonify, request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "sql-editor"))   # featurelake.registry

from featurelake.registry import NotFound, Registry  # noqa: E402

FLUSS_BOOTSTRAP = os.environ.get("FLUSS_BOOTSTRAP", "localhost:9123")
PORT = int(os.environ.get("PORT", "9052"))
REFRESH_S = int(os.environ.get("REFRESH_S", "15"))
TIMEOUT_S = float(os.environ.get("LOOKUP_TIMEOUT_S", "5"))
MAX_BATCH = 500

app = Flask(__name__)
app.json.sort_keys = False
registry = Registry()


# ── store definitions, refreshed from the registry ───────────────────────────

_stores = {"at": 0.0, "by_name": {}}
_stores_lock = threading.Lock()


def stores():
    with _stores_lock:
        if time.time() - _stores["at"] > REFRESH_S:
            by_name = {}
            for s in registry.stores():
                s["serving_columns"] = [c["name"] for c in s["columns"] if not c["deprecated"]]
                s["signature"] = (s["database"], s["key_column"], tuple(s["serving_columns"]))
                by_name[s["name"]] = s
            _stores.update(at=time.time(), by_name=by_name)
        return _stores["by_name"]


def store(name):
    s = stores().get(name)
    if not s:
        _stores["at"] = 0                 # created a moment ago? read the registry again
        s = stores().get(name)
    if not s:
        raise NotFound(name)
    return s


def describe(s):
    return {"name": s["name"], "table": f"fluss.{s['database']}.{s['name']}",
            "key": {"name": s["key_column"], "type": s["key_type"]},
            "columns": [{"name": c["name"], "type": c["type"], "role": c["role"], "feature": c["owner_feature"],
                         "description": c["description"]} for c in s["columns"] if not c["deprecated"]]
            + [{"name": "last_updated_at", "type": "TIMESTAMP(3)", "role": "system"}],
            "description": s.get("description")}


# ── Fluss: one connection, one lookuper per store ────────────────────────────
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


async def _connect():
    fluss = fluss_module()
    if fluss:
        _fluss["conn"] = await fluss.FlussConnection.create(fluss.Config({"bootstrap.servers": FLUSS_BOOTSTRAP}))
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


async def _lookuper(s):
    """A lookuper per store, rebuilt when the store's columns change (an added feature)."""
    cached = _fluss["lookupers"].get(s["name"])
    if cached and cached[0] == s["signature"]:
        return cached[1]
    import fluss
    table = await _fluss["conn"].get_table(fluss.TablePath(s["database"], s["name"]))
    lk = table.new_lookup().create_lookuper()
    _fluss["lookupers"][s["name"]] = (s["signature"], lk)
    return lk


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


def result(s, key, row):
    if not row:
        return {"store": s["name"], "key": key, "found": False}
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
    return {"store": s["name"], "key": key, "found": True, "features": features,
            "last_updated_at": updated, "age_seconds": age}


def lookup_many(s, keys):
    if _fluss["conn"] is None:
        raise ConnectionError(_fluss["error"] or "not connected to Fluss yet")

    async def run():
        lk = await _lookuper(s)
        return await asyncio.gather(*(lk.lookup({s["key_column"]: typed_key(s, k)}) for k in keys))

    try:
        rows = asyncio.run_coroutine_threadsafe(run(), _loop).result(timeout=TIMEOUT_S)
    except Exception:
        _fluss["lookupers"].pop(s["name"], None)   # a dropped/recreated table: rebuild next time
        raise
    return [result(s, k, r) for k, r in zip(keys, rows)]


# ── routes ───────────────────────────────────────────────────────────────────

def error(msg, status):
    return jsonify({"error": msg}), status


@app.get("/health")
def health():
    return jsonify({"fluss": "connected" if _fluss["conn"] else "down", "error": _fluss["error"],
                    "stores": len(stores())}), 200 if _fluss["conn"] else 503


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


@app.get("/v1/stores/<name>/<path:key>")
def get_key(name, key):
    t0 = time.time()
    try:
        s = store(name)
        out = lookup_many(s, [key])[0]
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
    keys = (request.get_json(silent=True) or {}).get("keys")
    if not isinstance(keys, list) or not keys:
        return error('body must be {"keys": [...]}', 400)
    if len(keys) > MAX_BATCH:
        return error(f"at most {MAX_BATCH} keys per request", 400)
    t0 = time.time()
    try:
        results = lookup_many(store(name), [str(k) for k in keys])
    except NotFound:
        return error(f"no store {name}", 404)
    except ValueError as e:
        return error(str(e), 400)
    except Exception as e:
        return error(f"lookup failed: {e}", 503)
    return jsonify({"results": results, "lookup_ms": round((time.time() - t0) * 1000, 2)})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
