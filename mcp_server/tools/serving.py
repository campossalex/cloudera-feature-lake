"""Serving: feature values for one key or a few, as the Lookup API serves them to models."""
from typing import Any

from mcp.server.fastmcp.exceptions import ToolError

from . import READ, call

MAX_KEYS = 100
TAG = {"client": "mcp"}       # a request parameter: the served log shows which answers an agent got


def _params(params):
    return {**(params or {}), **TAG}


def register(mcp, fl):
    @mcp.tool(annotations=READ)
    async def get_features(store: str, key: str, params: dict[str, Any] | None = None,
                           max_staleness: str | None = None, strict: bool = False) -> dict:
        """The served features of one entity key in a feature store, live from the online store.

        Returns found (false: the key has no row, defaults are served), features (column ->
        value), defaulted (columns that served their default), last_updated_at, age_seconds, and
        stale (older than the store's max staleness).
        params: request parameters of expression columns, e.g. {"stake": 120} for stake_ratio.
        max_staleness: override for this call, e.g. "30s", "10m". strict: serve defaults
        instead of stale values."""
        return await call(fl.get, store, key, max_staleness=max_staleness, strict=strict, params=_params(params))

    @mcp.tool(annotations=READ)
    async def get_features_batch(store: str, keys: list[str], params: dict[str, Any] | None = None,
                                 max_staleness: str | None = None, strict: bool = False) -> dict:
        """The served features of several keys of one store (at most 100), in the order given.
        Same fields per key as get_features."""
        if not keys:
            raise ToolError("keys is empty")
        if len(keys) > MAX_KEYS:
            raise ToolError(f"at most {MAX_KEYS} keys per call (got {len(keys)})")
        rows = await call(fl.lookup, store, keys, max_staleness=max_staleness, strict=strict, params=_params(params))
        return {"store": store, "results": rows}

    @mcp.tool(annotations=READ)
    async def get_feature_set(name: str, key: str, params: dict[str, Any] | None = None,
                              max_staleness: str | None = None, strict: bool | None = None) -> dict:
        """A feature set (the named list of columns one model reads) for one key, from every
        store it spans, with the set's own staleness rules: exactly what that model is served.
        Fields: features, found / stale / age_seconds per store, defaulted, and the set version."""
        return await call(fl.get_set, name, key, max_staleness=max_staleness, strict=strict, params=_params(params))

    @mcp.tool(annotations=READ)
    async def explain_value(store: str, key: str, column: str, params: dict[str, Any] | None = None) -> dict:
        """Why a key has the value it has in one column: the value served, whether it is the
        default, how old the row is and whether it is stale, the column's meaning, the feature
        (Flink job) that writes it, that job's state, and the column's checks."""
        desc = await call(fl.store, store)
        col = next((c for c in desc["columns"] if c["name"] == column), None)
        if not col:
            raise ToolError(f"store {store} has no column {column}: "
                            + ", ".join(c["name"] for c in desc["columns"]))
        got = await call(fl.get, store, key, params=_params(params))
        out = {"store": store, "key": key, "column": column, "found": got["found"],
               "value": (got.get("features") or {}).get(column),
               "defaulted": column in (got.get("defaulted") or []), "default": col.get("default"),
               "last_updated_at": got.get("last_updated_at"), "age_seconds": got.get("age_seconds"),
               "stale": got.get("stale"), "max_staleness_seconds": got.get("max_staleness"),
               "type": col["type"], "role": col["role"], "description": col.get("description")}
        if col["role"] == "expression":
            out.update(expression=col.get("expr"), params_needed=col.get("params"))
            return out
        if col.get("feature"):
            f = await call(fl.feature, store, col["feature"])
            outp = next((o for o in f.get("outputs") or [] if o["name"] == column), {})
            out.update(feature=f["name"], feature_description=f.get("description"), owner=f.get("owner"),
                       job=f.get("job_name"), job_state=(f.get("status") or {}).get("state"),
                       checks=outp.get("expect"), feature_last_updated=f.get("last_updated"))
            if f.get("job_group"):
                out.update(job_group=f["job_group"],
                           job_shared_with=[m["name"] for m in f.get("group_members") or []])
        return out
