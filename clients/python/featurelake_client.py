"""A small Python client for FeatureLake (standard library only; pandas for the *_df calls).

Online, through the Lookup API (url, default FEATURELAKE_URL or :9052):

    from featurelake_client import Client
    fl = Client("http://node:9052", api_key=None, app_url="http://node:8094")
    fl.stores()                                       # the catalog: stores, columns, defaults
    fl.get("player_feature_store", "P-TEST")          # one key -> {"features": {...}, ...}
    fl.get("player_feature_store", "P-TEST", max_staleness="30s", strict=True)
    fl.get("player_feature_store", "P-TEST", params={"stake": 120})   # expression columns
    fl.lookup("player_feature_store", ["P-1", "P-2"]) # many keys, in order
    fl.lookup_df("player_feature_store", keys)        # a pandas DataFrame
    fl.get_set("risk_model_v1", "P-TEST", params={"stake": 120})      # a feature set

Through the app (app_url, default FEATURELAKE_APP_URL or :8094), from the history the
stores keep in Iceberg:

    fl.profile("player_feature_store", "bets_last_10min", days=30)   # per day, a Flink batch job

A missing key is not an error: the result has "found": False (and the columns' defaults).
"""
import json
import os
import urllib.error
import urllib.parse
import urllib.request

__all__ = ["Client", "FeatureLakeError"]
__version__ = "0.2.0"


class FeatureLakeError(Exception):
    def __init__(self, status, message):
        super().__init__(f"{status}: {message}")
        self.status = status


class Client:
    def __init__(self, url=None, api_key=None, timeout=10, app_url=None):
        self.url = (url or os.environ.get("FEATURELAKE_URL") or "http://localhost:9052").rstrip("/")
        self.app_url = (app_url or os.environ.get("FEATURELAKE_APP_URL") or "http://localhost:8094").rstrip("/")
        self.api_key = api_key if api_key is not None else os.environ.get("FEATURE_API_KEY") or None
        self.timeout = timeout

    def _call(self, method, path, body=None, params=None, ok=(200,), base=None, raw=False):
        q = {k: v for k, v in (params or {}).items() if v is not None}
        url = (base or self.url) + path + ("?" + urllib.parse.urlencode(q) if q else "")
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        req = urllib.request.Request(url, method=method, headers=headers,
                                     data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.read().decode() if raw else json.load(r)
        except urllib.error.HTTPError as e:
            try:
                data = json.load(e)
            except ValueError:
                data = {"error": e.reason}
            if e.code in ok:
                return data
            raise FeatureLakeError(e.code, data.get("error") or e.reason) from None
        except urllib.error.URLError as e:
            raise FeatureLakeError(0, f"{self.url} is not answering: {e.reason}") from None

    # ── catalog ──
    def stores(self):
        return self._call("GET", "/v1/stores")["stores"]

    def store(self, store):
        return self._call("GET", f"/v1/stores/{urllib.parse.quote(store)}")

    def features(self, store, tag=None):
        """The served columns of a store, optionally only those of features with a tag."""
        cols = [c for c in self.store(store)["columns"] if c.get("role") != "system"]
        return [c for c in cols if not tag or tag in (c.get("tags") or [])]

    def stats(self, store):
        return self._call("GET", f"/v1/stores/{urllib.parse.quote(store)}/stats")

    # ── lookups ──
    @staticmethod
    def _staleness(v):
        return None if v is None else str(v)

    def get(self, store, key, max_staleness=None, strict=False, params=None):
        """params: request parameters of the store's expression columns, e.g. {"stake": 120}."""
        r = self._get(store, key, max_staleness, strict, params)
        if "found" not in r:                        # a 404 for the store, not for the key
            raise FeatureLakeError(404, r.get("error") or "not found")
        return r

    def _get(self, store, key, max_staleness, strict, params=None):
        return self._call("GET", f"/v1/stores/{urllib.parse.quote(store)}/{urllib.parse.quote(str(key), safe='')}",
                          params={**(params or {}), "max_staleness": self._staleness(max_staleness),
                                  "strict": "1" if strict else None},
                          ok=(200, 404))

    def lookup(self, store, keys, max_staleness=None, strict=False, params=None):
        keys, out = [str(k) for k in keys], []
        for i in range(0, len(keys), 500):          # the API takes at most 500 keys a request
            body = {"keys": keys[i:i + 500], "strict": bool(strict)}
            if max_staleness is not None:
                body["max_staleness"] = self._staleness(max_staleness)
            if params:
                body["params"] = params
            out += self._call("POST", f"/v1/stores/{urllib.parse.quote(store)}/lookup", body)["results"]
        return out

    # ── feature sets ──
    def sets(self):
        return self._call("GET", "/v1/sets")["sets"]

    def get_set(self, name, key, max_staleness=None, strict=None, params=None):
        r = self._call("GET", f"/v1/sets/{urllib.parse.quote(name)}/{urllib.parse.quote(str(key), safe='')}",
                       params={**(params or {}), "max_staleness": self._staleness(max_staleness),
                               "strict": None if strict is None else ("1" if strict else "0")}, ok=(200, 404))
        if "found" not in r:
            raise FeatureLakeError(404, r.get("error") or "not found")
        return r

    def lookup_set(self, name, keys, max_staleness=None, strict=None, params=None):
        keys, out = [str(k) for k in keys], []
        for i in range(0, len(keys), 500):
            body = {"keys": keys[i:i + 500]}
            if strict is not None:
                body["strict"] = bool(strict)
            if max_staleness is not None:
                body["max_staleness"] = self._staleness(max_staleness)
            if params:
                body["params"] = params
            out += self._call("POST", f"/v1/sets/{urllib.parse.quote(name)}/lookup", body)["results"]
        return out

    # ── offline: profiles (the app, from the Iceberg history) ──
    def _app(self, method, path, body=None, params=None, raw=False, timeout=None):
        t, self.timeout = self.timeout, timeout or max(self.timeout, 60)
        try:
            return self._call(method, "/api/fl" + path, body, params, base=self.app_url, raw=raw)
        finally:
            self.timeout = t

    def profile(self, store, feature, days=None, refresh=False):
        """The feature's columns per day over the last `days` days (default: the store's)."""
        return self._app("GET", f"/stores/{urllib.parse.quote(store)}/features/{urllib.parse.quote(feature)}/profile",
                         params={"days": days, "refresh": "1" if refresh else None}, timeout=900)

    def lookup_df(self, store, keys, **kw):
        import pandas as pd
        rows = [{"key": r["key"], "found": r["found"], **(r.get("features") or {}),
                 "last_updated_at": r.get("last_updated_at"), "stale": r.get("stale")}
                for r in self.lookup(store, keys, **kw)]
        return pd.DataFrame(rows)
