"""Health and operations: is serving healthy, are the jobs running, what broke, how has a
feature moved over the last days. Plus the prompts that chain them."""
from mcp.server.fastmcp.exceptions import ToolError

from . import READ, call, capped


def register(mcp, fl):
    @mcp.tool(annotations=READ)
    async def store_health(store: str) -> dict:
        """Serving health of a store over the last 5 minutes of lookups: lookups per second,
        found %, row age (p50, max, seconds), stale %, defaults served per column, and how many
        served values broke each column's checks."""
        return await call(fl.stats, store)

    @mcp.tool(annotations=READ)
    async def job_status(name: str | None = None, only_problems: bool = False) -> dict:
        """The Flink jobs the feature store defines (features, job groups, ingest, history
        copies) and the state of each. name: one job, a substring, or a feature's name (a
        feature in a job group runs in its group's job, kind "group"). only_problems: just
        those not RUNNING."""
        jobs = await call(fl.jobs)
        if name:
            # A feature's name also finds its job group's job.
            own = {f.get("job_name") for st in await call(fl.catalog) for f in st.get("features") or []
                   if f["name"] == name and f.get("job_name")}
            jobs = [j for j in jobs if name in j["name"] or name == j.get("ref") or j["name"] in own]
            if not jobs:
                raise ToolError(f"no job matches {name}")
        summary = {}
        for j in jobs:
            summary[j["state"]] = summary.get(j["state"], 0) + 1
        if only_problems:
            jobs = [j for j in jobs if j["state"] != "RUNNING"]
        return {"summary": summary, **capped(jobs)}

    @mcp.tool(annotations=READ)
    async def recent_alerts(limit: int = 20) -> dict:
        """The latest job alerts, newest first: a job failed, was lost, restarted or recovered."""
        return capped(await call(fl.alerts, max(1, min(int(limit), 200))))

    @mcp.tool(annotations=READ)
    async def feature_trend(store: str, feature: str, days: int | None = None) -> dict:
        """A feature's columns per day over the last `days` days (1 to 365; default the
        store's setting), from the history kept in Iceberg: row versions written, null count,
        and min / mean / max for numbers, with the checks each column should meet. Runs a
        Flink batch job (needs a free task slot); cached for an hour."""
        p = await call(fl.profile, store, feature, days=days)
        p.pop("sql", None)
        return p

    @mcp.prompt()
    def investigate_stale_feature(store: str, feature: str) -> str:
        """Find out why a feature is stale, missing or wrong."""
        return (f"Investigate feature {feature} of store {store} in FeatureLake.\n"
                f"1. describe_feature({store!r}, {feature!r}): its source, job and checks.\n"
                f"2. job_status(name={feature!r}) and recent_alerts(): is its job running, did it fail or restart?\n"
                f"3. store_health({store!r}): row age, stale % and broken checks right now.\n"
                f"4. lineage('feature', '{store}.{feature}') then job_status for its sources' ingest jobs.\n"
                f"5. feature_trend({store!r}, {feature!r}, days=7): did volume or values change on some day?\n"
                "Conclude with the most likely cause, the evidence, and the next step to fix it.")

    @mcp.prompt()
    def explain_entity(key: str, feature_set: str = "risk_model_v1", params: str = "") -> str:
        """Explain what the features of one entity say, as a model would see them."""
        extra = f" with params {params}" if params else ""
        return (f"Call get_feature_set({feature_set!r}, {key!r}{extra}). For each feature, say what it "
                "means (describe_store gives each column's description), whether the value is a default "
                "or stale, and which values are unusual given the column's checks. Then summarise the "
                "overall picture of this entity in two or three sentences. Use explain_value for any "
                "value that looks wrong.")
