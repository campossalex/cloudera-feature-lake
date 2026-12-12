"""Catalog and discovery: what stores, features, sets and sources exist, and what reads what."""
from typing import Literal

from mcp.server.fastmcp.exceptions import ToolError

from . import READ, call, capped


def _state(x):
    return (x.get("status") or {}).get("state")


def register(mcp, fl):
    @mcp.tool(annotations=READ)
    async def list_stores() -> dict:
        """Every feature store: its entity key, description, owner, number of features, max
        staleness (seconds) and whether it keeps history in Iceberg."""
        stores = await call(fl.catalog)
        return capped({"name": s["name"], "key": s["key_column"], "description": s.get("description"),
                       "owner": s.get("owner"), "features": len(s.get("features") or []),
                       "max_staleness_seconds": s.get("max_staleness"), "history": bool(s.get("history"))}
                      for s in stores)

    @mcp.tool(annotations=READ)
    async def describe_store(store: str) -> dict:
        """One store: its key, every served column (type, meaning, default, the feature that
        writes it, tags), its expression columns and their request parameters, and the state of
        each feature's Flink job."""
        desc = await call(fl.store, store)
        detail = await call(fl.store_detail, store)
        desc["features"] = [{"name": f["name"], "outputs": f["outputs"], "description": f.get("description"),
                             "tags": f.get("tags"), "owner": f.get("owner"), "job_state": _state(f)}
                            for f in detail.get("features") or []]
        desc["history_table"] = detail.get("history_table")
        return desc

    @mcp.tool(annotations=READ)
    async def search_features(query: str) -> dict:
        """Find features by words in their name, description or columns, or by tag with
        "#tag" (e.g. "#fraud"). Returns store, feature, columns, tags, owner and job state."""
        q = query.strip().lower()
        tag = q[1:] if q.startswith("#") else None
        hits = []
        for st in await call(fl.catalog):
            for f in st.get("features") or []:
                tags = [t.lower() for t in f.get("tags") or []]
                text = " ".join([f["name"], f.get("description") or "", *f["outputs"]]).lower()
                if (tag and tag in tags) or (not tag and all(w in text for w in q.split())):
                    hits.append({"store": st["name"], "feature": f["name"], "columns": f["outputs"],
                                 "description": f.get("description"), "tags": f.get("tags"),
                                 "owner": f.get("owner"), "job_state": _state(f)})
        return capped(hits)

    @mcp.tool(annotations=READ)
    async def describe_feature(store: str, feature: str) -> dict:
        """One feature: what it computes (its definition), the Flink SQL it runs, its output
        columns with defaults and checks, owner, tags, version, job state and recent deployments."""
        f = await call(fl.feature, store, feature)
        return {"store": store, "name": f["name"], "description": f.get("description"), "owner": f.get("owner"),
                "tags": f.get("tags"), "mode": f.get("mode"), "template": f.get("template_label"),
                "definition": f.get("spec") if f.get("mode") != "sql" else {"sql": f.get("sql")},
                "outputs": f.get("outputs"), "version": f.get("version"), "job": f.get("job_name"),
                "job_group": f.get("job_group"),
                "group_members": [m["name"] for m in f.get("group_members") or []],
                "job_state": _state(f), "job_error": (f.get("status") or {}).get("error"),
                "sql": f.get("script"), "sql_error": f.get("script_error"),
                "deployments": [{k: d.get(k) for k in ("version", "job_id", "state", "started_at", "updated_at", "error")}
                                for d in (f.get("deployments") or [])[:3]]}

    @mcp.tool(annotations=READ)
    async def list_feature_sets() -> dict:
        """The feature sets: named, versioned lists of store.column, each the inputs of one model."""
        return capped(await call(fl.sets))

    @mcp.tool(annotations=READ)
    async def describe_feature_set(name: str) -> dict:
        """One feature set: its columns, staleness rules, owner, tags and every version."""
        return await call(fl.feature_set, name)

    @mcp.tool(annotations=READ)
    async def list_sources() -> dict:
        """The data sources (Kafka topics, CDC tables, Fluss tables, HTTP APIs synced into Fluss), the features that read
        each, and the state of its ingest job when it is materialized into Fluss."""
        return capped({"name": s["name"], "kind": s.get("kind"), "description": s.get("description"),
                       "used_by": s.get("used_by"), "ingest_job": s.get("ingest_job"),
                       "ingest_state": _state({"status": s.get("ingest_status")}) if s.get("ingest_status") else None,
                       "tags": s.get("tags"), "owner": s.get("owner")}
                      for s in await call(fl.sources))

    @mcp.tool(annotations=READ)
    async def lineage(kind: Literal["source", "store", "feature"], name: str) -> dict:
        """What feeds and what reads a source, a store or a feature ("store.feature" for a
        feature): the impact of changing or losing it."""
        sources = await call(fl.sources)
        reads = {}                                     # "store.feature" -> [sources]
        for s in sources:
            for f in s.get("used_by") or []:
                reads.setdefault(f, []).append(s["name"])
        sets = await call(fl.sets)

        def sets_reading(prefix):
            return [x["name"] for x in sets if any(r.startswith(prefix) for r in x.get("features") or [])]

        if kind == "source":
            src = next((s for s in sources if s["name"] == name), None)
            if not src:
                raise ToolError(f"no source {name}")
            feats = src.get("used_by") or []
            stores = sorted({f.split(".")[0] for f in feats})
            return {"source": name, "ingest_job": src.get("ingest_job"), "features": feats, "stores": stores,
                    "feature_sets": sorted({x for st in stores for x in sets_reading(st + ".")})}
        if kind == "store":
            st = await call(fl.store_detail, name)
            feats = [f"{name}.{f['name']}" for f in st.get("features") or []]
            return {"store": name, "features": {f: reads.get(f, []) for f in feats},
                    "sources": sorted({s for f in feats for s in reads.get(f, [])}),
                    "feature_sets": sets_reading(name + "."), "history_table": st.get("history_table"),
                    "served_by": f"Lookup API /v1/stores/{name}/<key>"}
        if "." not in name:
            raise ToolError('a feature is "store.feature"')
        store, feature = name.split(".", 1)
        f = await call(fl.feature, store, feature)
        cols = [o["name"] for o in f.get("outputs") or []]
        return {"feature": name, "sources": reads.get(name, []), "store": store, "columns": cols,
                "feature_sets": sorted({x["name"] for x in sets
                                        if any(r in (x.get("features") or []) for r in (f"{store}.{c}" for c in cols))}),
                "job": f.get("job_name")}

    # Resources: the same descriptions, for a client to attach as context.
    @mcp.resource("featurelake://stores/{store}", mime_type="application/json")
    async def store_resource(store: str) -> dict:
        """A store's columns, defaults, expression columns and serving rules."""
        return await call(fl.store, store)

    @mcp.resource("featurelake://sets/{name}", mime_type="application/json")
    async def set_resource(name: str) -> dict:
        """A feature set's columns and versions."""
        return await call(fl.feature_set, name)

    @mcp.resource("featurelake://features/{store}/{feature}", mime_type="application/json")
    async def feature_resource(store: str, feature: str) -> dict:
        """A feature's definition and generated SQL."""
        f = await call(fl.feature, store, feature)
        return {k: f.get(k) for k in ("store", "name", "description", "owner", "tags", "mode", "spec", "sql",
                                       "outputs", "version", "script")}
