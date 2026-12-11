"""FeatureLake MCP server: the feature store as tools for LLM agents.

Two audiences, one server:
  - agents that *consume* features: the same values a model is served (defaults, staleness,
    on-demand expressions, feature sets), through the Lookup API, so there is no second
    serving path to drift from;
  - people who *run* the feature store: the catalog, lineage, health, job states, alerts and
    daily trends, and (with MCP_ALLOW_WRITE=1) drafting, validating, saving and deploying
    features.

Every tool is a thin call to the two HTTP APIs (clients/python/featurelake_client.py): the
Lookup API (FEATURELAKE_URL, :9052) and the app (FEATURELAKE_APP_URL, :8094). No logic of
either is copied here.

    python server.py                 streamable HTTP on :$MCP_PORT (9053), path /mcp
    python server.py --stdio         stdio, for a local MCP client configuration

Environment:
    FEATURELAKE_URL, FEATURELAKE_APP_URL   the two APIs (defaults: localhost)
    FEATURE_API_KEY                        forwarded to the Lookup API as X-API-Key
    MCP_TOKEN                              HTTP clients must send Authorization: Bearer <token>
    MCP_ALLOW_WRITE=1                      register the authoring tools (off: not even listed)
    MCP_HOST, MCP_PORT                     bind address (0.0.0.0, 9053)
"""
import hmac
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "clients", "python"))

from mcp.server.fastmcp import FastMCP  # noqa: E402
from mcp.server.transport_security import TransportSecuritySettings  # noqa: E402

from featurelake_client import Client  # noqa: E402
from tools import authoring, catalog, ops, serving  # noqa: E402

INSTRUCTIONS = """FeatureLake is a real-time feature store on Cloudera (Flink jobs write features into Fluss
primary-key tables; every change is also kept in Iceberg). A *store* is one table keyed by an
entity (e.g. player_id); its columns are written by *features* (one Flink job each).

Serving rules, applied by every lookup tool exactly as for production models:
- a column with a default serves it when its value is null or the key has no row ("defaulted");
- a row older than the store's max staleness is "stale"; strict=true serves defaults instead;
- expression columns (role "expression") are computed per lookup from the row and request
  parameters, e.g. stake_ratio needs params={"stake": 120};
- a feature set is a named list of store.column that one model reads, served in one call.

Start with list_stores or search_features to find names; describe_store shows columns,
defaults and which feature writes each one. For "why is X wrong/stale", use explain_value,
store_health, job_status, recent_alerts and feature_trend."""


def build(fl=None, allow_write=None):
    """The FastMCP server. fl: a featurelake_client.Client (from the environment by default)."""
    fl = fl or Client(timeout=15)
    if allow_write is None:
        allow_write = os.environ.get("MCP_ALLOW_WRITE", "").strip().lower() in ("1", "true", "yes")
    mcp = FastMCP("featurelake", instructions=INSTRUCTIONS,
                  host=os.environ.get("MCP_HOST", "0.0.0.0"), port=int(os.environ.get("MCP_PORT", "9053")),
                  stateless_http=True, json_response=True,
                  # A bearer token guards it (MCP_TOKEN), and clients reach it by the node's
                  # name or address: no Host allow-list.
                  transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    serving.register(mcp, fl)
    catalog.register(mcp, fl)
    ops.register(mcp, fl)
    if allow_write:
        authoring.register(mcp, fl)
    mcp.allow_write = allow_write
    return mcp


def http_app(mcp, token=None):
    """The streamable-HTTP ASGI app with /health and, when token is set, bearer auth."""
    from starlette.responses import JSONResponse

    @mcp.custom_route("/health", methods=["GET"])
    async def health(_request):
        return JSONResponse({"status": "ok", "write_tools": mcp.allow_write, "auth": bool(token)})

    app = mcp.streamable_http_app()
    if not token:
        return app
    expected = f"Bearer {token}".encode()

    async def guarded(scope, receive, send):
        if scope["type"] == "http" and scope["path"] != "/health":
            got = dict(scope["headers"]).get(b"authorization", b"")
            if not hmac.compare_digest(got, expected):
                await JSONResponse({"error": "missing or wrong bearer token (MCP_TOKEN)"}, status_code=401)(scope, receive, send)
                return
        await app(scope, receive, send)
    return guarded


def main():
    mcp = build()
    if "--stdio" in sys.argv:
        mcp.run("stdio")
        return
    import uvicorn
    token = os.environ.get("MCP_TOKEN", "").strip() or None
    if not token:
        print("warning: MCP_TOKEN is not set: anyone who reaches the port can call the tools", file=sys.stderr)
    uvicorn.run(http_app(mcp, token), host=mcp.settings.host, port=mcp.settings.port, log_level="info")


if __name__ == "__main__":
    main()
