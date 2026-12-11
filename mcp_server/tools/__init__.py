"""The MCP tools, by group: serving, catalog, ops (read) and authoring (write, opt-in)."""
import anyio
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations

from featurelake_client import FeatureLakeError

READ = ToolAnnotations(readOnlyHint=True, openWorldHint=False)
MAX_LIST = 100


async def call(fn, *args, **kw):
    """Run a blocking client call off the event loop; API errors become tool errors with the
    API's own message (the agent can explain "needs a free task slot", "no store x"...)."""
    try:
        return await anyio.to_thread.run_sync(lambda: fn(*args, **kw))
    except FeatureLakeError as e:
        what = {0: "unreachable", 400: "refused", 404: "not found", 409: "conflict", 422: "Flink refused it",
                502: "a cluster service did not answer"}.get(e.status, f"HTTP {e.status}")
        raise ToolError(f"{what}: {e.message}") from None


def capped(items, limit=MAX_LIST):
    items = list(items)
    return {"items": items[:limit], "count": len(items), "truncated": len(items) > limit}
