"""Authoring (only with MCP_ALLOW_WRITE=1): draft, check, save and deploy features and sets.

Nothing here deletes anything, imports or exports definitions, or runs arbitrary SQL: those
stay in the app."""
import os
from typing import Any

from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations

from . import READ, call

SAVE = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False)
RUN = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False)

DEFINITION = """definition: a feature as the app's wizard writes it, e.g.
  {"name": "payout_sum_30min", "description": "...", "tags": ["fraud"], "owner": "risk-team",
   "mode": "wizard",
   "spec": {"template": "window_agg", "source": "bet_settlements", "function": "SUM",
            "argument": "payout", "window": {"size": 30, "unit": "MINUTE"}, "time": "processing"},
   "outputs": [{"name": "payout_sum_30min", "type": "DOUBLE", "role": "feature", "default": 0,
                "expect": {"min": 0}}],
   "last_updated": "event"}
templates: window_agg (COUNT, SUM, AVG, MIN, MAX, COUNT_DISTINCT over a window) and latest
(the latest value of source columns). Expert mode: {"mode": "sql", "sql": "SELECT <key>, ... FROM ..."}.
Job group: window_agg features with the same source, window, time, filter, reset and runtime
settings can share one Flink job: add "job_group": "<name>" to spec (each member keeps its own
aggregate, column, checks and reset value). Deploying a member redeploys the group's job.
describe_feature on an existing feature shows a complete, working definition."""


def _page(fl, store, feature):
    base = os.environ.get("FEATURELAKE_PUBLIC_APP_URL") or fl.app_url
    return f"{base}/stores/{store}/features/{feature}"


def _with_name(definition):
    if not isinstance(definition, dict) or not definition.get("name"):
        raise ToolError("definition needs a name")
    return definition


def register(mcp, fl):
    @mcp.tool(annotations=READ, description="The Flink SQL an unsaved feature definition generates. Saves nothing.\n" + DEFINITION)
    async def draft_feature(store: str, definition: dict[str, Any]) -> dict:
        return await call(fl.draft_sql, store, _with_name(definition))

    @mcp.tool(annotations=READ, description="Check an unsaved definition with Flink (EXPLAIN): the plan, or "
                                            "Flink's error. Saves nothing.\n" + DEFINITION)
    async def validate_feature(store: str, definition: dict[str, Any]) -> dict:
        return {"valid": True, "plan": await call(fl.validate, store, _with_name(definition))}

    @mcp.tool(annotations=READ, description="Sample rows an unsaved definition would write, from a short "
                                            "Flink run (needs a free task slot). Saves nothing.\n" + DEFINITION)
    async def preview_feature(store: str, definition: dict[str, Any], limit: int = 20, seconds: int = 20) -> dict:
        return await call(fl.preview, store, _with_name(definition), max(1, min(limit, 100)), max(5, min(seconds, 60)))

    @mcp.tool(annotations=SAVE, description="Save a feature: create it, or update it (a new version) when it "
                                            "exists. Adds its columns to the store. Does not deploy.\n" + DEFINITION)
    async def save_feature(store: str, definition: dict[str, Any]) -> dict:
        f = await call(fl.save_feature, store, _with_name(definition))
        return {"saved": f"{store}.{f['name']}", "version": f.get("version"), "added_columns": f.get("added_columns"),
                "job": f.get("job_name"), "page": _page(fl, store, f["name"])}

    @mcp.tool(annotations=RUN)
    async def deploy_feature(store: str, feature: str, restart: bool = False) -> dict:
        """Start a feature's Flink job (from its last savepoint or checkpoint when there is
        one). restart: redeploy a running job. Takes a task slot of the Flink session."""
        r = await call(fl.deploy_feature, store, feature, restart=restart)
        return {**r, "page": _page(fl, store, feature)}

    @mcp.tool(annotations=RUN)
    async def stop_feature(store: str, feature: str, savepoint: bool = True) -> dict:
        """Stop a feature's Flink job (with a savepoint, to resume later). Its columns stop
        updating, so lookups grow stale."""
        return await call(fl.stop_feature, store, feature, savepoint=savepoint)

    @mcp.tool(annotations=SAVE)
    async def save_feature_set(name: str, features: list[str], description: str | None = None,
                               owner: str | None = None, tags: list[str] | None = None,
                               max_staleness: int | None = None, strict: bool = False) -> dict:
        """Create or update a feature set: features are "store.column" names. A change of its
        columns or rules makes a new version; the Lookup API serves it within 15 s."""
        body = {"name": name, "features": features, "description": description, "owner": owner,
                "tags": tags or [], "max_staleness": max_staleness, "strict": strict}
        return await call(fl.save_feature_set, body)

    @mcp.tool(annotations=SAVE)
    async def set_serving_rules(store: str, max_staleness: int | None = None,
                                defaults: dict[str, Any] | None = None) -> dict:
        """Change how a store is served, without redeploying anything: max_staleness (seconds;
        older rows are "stale") and/or column defaults ({column: value}, served when the value
        is null or the key has no row; null removes a default). Applied within 15 s."""
        if max_staleness is None and not defaults:
            raise ToolError("nothing to change: give max_staleness and/or defaults")
        out = {"store": store}
        if max_staleness is not None:
            st = await call(fl.update_store, store, max_staleness=int(max_staleness))
            out["max_staleness"] = st.get("max_staleness")
        if defaults:
            desc = await call(fl.store, store)
            owners = {c["name"]: c.get("feature") for c in desc["columns"]}
            by_feature = {}
            for col, v in defaults.items():
                if not owners.get(col):
                    raise ToolError(f"{col} is not a feature column of {store}")
                by_feature.setdefault(owners[col], {})[col] = v
            for fname, cols in by_feature.items():
                f = await call(fl.feature, store, fname)
                outputs = []
                for o in f["outputs"]:
                    o = dict(o)
                    if o["name"] in cols:
                        if cols[o["name"]] is None:
                            o.pop("default", None)
                        else:
                            o["default"] = cols[o["name"]]
                    outputs.append(o)
                keep = ("name", "description", "tags", "owner", "mode", "spec", "sql", "last_updated")
                await call(fl.save_feature, store, {**{k: f.get(k) for k in keep}, "outputs": outputs})
            out["defaults"] = defaults
        return out
