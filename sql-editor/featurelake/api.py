"""HTTP API of the feature-store application, under /api/fl/. The pages in static/ call
it; install.sh uses /api/fl/import and /api/fl/deploy-all.

Errors come back as {"error": "..."} with 400 (a definition the generator refuses),
404 (unknown name), 409 (a conflict: a column owned by another feature, a name in use),
422 (Flink refused it: validation, deploy) or 502 (a cluster service did not answer).
"""
import copy
import functools
import os
import time

import requests
from flask import Blueprint, jsonify, request

from . import discovery, graph, offline, sqlgen
from . import expr as fexpr
from .engine import Engine, EngineError
from .gateway import GatewayError, close_session, open_session, query_rows, short_error
from .registry import Conflict, NotFound, Registry, check_profile_days

bp = Blueprint("featurelake", __name__)
MASK = "••••••"
FEATURE_API = os.environ.get("FEATURE_API_URL", "http://localhost:9052").rstrip("/")

_state = {}


def reg():
    if "reg" not in _state:
        _state["reg"] = Registry()
    return _state["reg"]


def engine():
    if "engine" not in _state:
        _state["engine"] = Engine(reg())
    return _state["engine"]


def init(start_reconciler=True):
    """Open the registry (creating its tables) and start the reconciler loop."""
    engine()
    if start_reconciler and os.environ.get("RECONCILER", "1") == "1":
        engine().start_reconciler()


def handle(fn):
    @functools.wraps(fn)
    def wrapper(*a, **kw):
        try:
            return fn(*a, **kw)
        except sqlgen.DefinitionError as e:
            return jsonify({"error": str(e)}), 400
        except NotFound as e:
            return jsonify({"error": str(e).strip("'\"")}), 404
        except Conflict as e:
            return jsonify({"error": str(e)}), 409
        except (EngineError, discovery.DiscoveryError) as e:
            return jsonify({"error": str(e)}), 422
        except GatewayError as e:
            return jsonify({"error": short_error(str(e))}), 502
        except requests.RequestException as e:
            return jsonify({"error": f"a cluster service did not answer: {e}"}), 502
        except (KeyError, TypeError, ValueError) as e:
            return jsonify({"error": f"bad request: {e}"}), 400
    return wrapper


def body():
    return request.get_json(silent=True) or {}


# ── sources ──────────────────────────────────────────────────────────────────

def masked(src):
    s = copy.deepcopy(src)
    if (s.get("connection") or {}).get("password"):
        s["connection"]["password"] = MASK
    return s


def with_usage(src, features):
    src = masked(src)
    src["used_by"] = [f"{f['store']}.{f['name']}" for f in features if src["name"] in sqlgen.feature_sources(f)]
    if sqlgen.is_materialized(src):
        src["ingest_job"] = sqlgen.ingest_job_name(src)
    src["relation"] = sqlgen.relation(src)
    return src


@bp.get("/api/fl/config")
def config():
    e = engine()
    return jsonify({"env": {k: v for k, v in e.env.items()}, "featureApi": FEATURE_API,
                    "registry": reg().dialect, "kinds": sqlgen.KINDS, "functions": sqlgen.FUNCTIONS,
                    "units": sqlgen.UNITS})


@bp.get("/api/fl/sources")
@handle
def sources_list():
    feats = reg().features()
    out = [with_usage(s, feats) for s in reg().sources()]
    for s in out:
        if s.get("ingest_job"):
            s["ingest_status"] = engine().job_status(s["ingest_job"])
    return jsonify({"sources": out})


@bp.get("/api/fl/sources/<name>")
@handle
def source_get(name):
    feats = reg().features()
    s = with_usage(reg().source(name), feats)
    src = reg().source(name)
    usage = []
    for f in feats:
        if name not in sqlgen.feature_sources(f):
            continue
        spec = f.get("spec") or {}
        reads = ("kafka" if sqlgen.reads_direct(f, src) else
                 "union" if spec.get("history") and spec.get("source") == name else
                 "fluss" if sqlgen.is_materialized(src) else src["kind"])
        job = sqlgen.job_name(f)
        st = engine().feature_status(f)
        usage.append({"store": f["store"], "feature": f["name"], "description": f.get("description"),
                      "outputs": [o["name"] for o in f.get("outputs") or []], "reads": reads,
                      "job_name": job, "state": (st or {}).get("state")})
    s["usage"] = usage
    if s.get("ingest_job"):
        s["ingest_status"] = engine().job_status(s["ingest_job"])
        s["deployments"] = reg().deployments(s["ingest_job"])
    return jsonify(s)


@bp.post("/api/fl/sources")
@handle
def source_create():
    return jsonify(masked(reg().save_source(body(), create=True))), 201


@bp.put("/api/fl/sources/<name>")
@handle
def source_update(name):
    b = body()
    b["name"] = name
    old = reg().source(name)
    if (b.get("connection") or {}).get("password") == MASK:
        b["connection"]["password"] = (old.get("connection") or {}).get("password")
    return jsonify(masked(reg().save_source(b)))


@bp.delete("/api/fl/sources/<name>")
@handle
def source_delete(name):
    src = reg().source(name)
    if sqlgen.is_materialized(src):
        engine().stop(sqlgen.ingest_job_name(src), savepoint=False)
    reg().delete_source(name)
    return jsonify({"deleted": name})


@bp.post("/api/fl/sources/<name>/sample")
@handle
def source_sample(name):
    src = reg().source(name)
    if src["kind"] == "http":
        from . import httpsource   # the API's first page, read in Python: no job needed
        cols, rows = httpsource.sample(src, int(body().get("limit", 10)))
        return jsonify({"columns": cols, "rows": rows, "from": "api"})
    cols, rows = engine().sample_source(name, int(body().get("limit", 10)))
    return jsonify({"columns": cols, "rows": rows})


@bp.post("/api/fl/sources/<name>/deploy")
@handle
def source_deploy(name):
    return jsonify(engine().deploy("ingest", name, restart=bool(body().get("restart"))))


@bp.post("/api/fl/sources/<name>/stop")
@handle
def source_stop(name):
    return jsonify(engine().stop(sqlgen.ingest_job_name(reg().source(name)), savepoint=body().get("savepoint", True)))


@bp.post("/api/fl/sources/ddl")
@handle
def source_ddl_preview():
    """The DDL a source definition generates (unsaved), for the source wizard."""
    s = body()
    out = {"ddl": sqlgen.source_ddl(s, "preview", engine().env) if s.get("kind") != "fluss" else "",
           "views": sqlgen.source_views(s)}
    if sqlgen.is_materialized(s):
        out["materialized"] = sqlgen.materialized_ddl(s)
        out["ingest"] = sqlgen.ingest_script(s, engine().env)
    return jsonify(out)


# ── discovery ────────────────────────────────────────────────────────────────

@bp.post("/api/fl/discover")
@handle
def discover():
    b = body()
    kind, c, env = b.get("kind"), b.get("connection") or {}, engine().env
    if kind == "kafka":
        if (b.get("format") or "json") == "avro":
            subject = c.get("subject") or f"{c['topic']}-value"
            return jsonify(discovery.discover_kafka_avro(c.get("registry_url") or env["schema_registry_confluent_url"], subject))
        return jsonify(discovery.discover_kafka_json(c.get("bootstrap") or env["kafka_bootstrap"], c["topic"]))
    if kind == "fluss":
        return jsonify(discovery.discover_fluss(env, c.get("database"), c.get("table")))
    if kind == "http":
        from . import httpsource
        return jsonify(httpsource.discover({"name": b.get("name") or "new", "kind": "http", "connection": c}))
    if kind in ("cdc_postgres", "cdc_mysql"):
        if c.get("password") == MASK and b.get("name"):
            c["password"] = (reg().source(b["name"]).get("connection") or {}).get("password")
        fn = discovery.discover_postgres if kind == "cdc_postgres" else discovery.discover_mysql
        return jsonify(fn(c, c.get("table")))
    raise sqlgen.DefinitionError(f"unknown source kind {kind}")


@bp.get("/api/fl/http-presets")
@handle
def http_presets():
    """Form defaults of the HTTP API source kind (generic, HubSpot, Salesforce)."""
    from . import httpsource
    return jsonify({"presets": httpsource.PRESETS, "pagination": httpsource.PAGINATION, "auth": httpsource.AUTH})


@bp.get("/api/fl/runtime-info")
@handle
def runtime_info():
    """What a job's parallelism is measured against: the partitions of the Kafka topics and
    the buckets of the Fluss tables it reads (?sources=a,b; ?store= for the table it writes),
    and the Flink session's task slots."""
    env = engine().env
    out = {"sources": [], "max_parallelism": sqlgen.MAX_PARALLELISM}
    for name in filter(None, (request.args.get("sources") or "").split(",")):
        try:
            s = reg().source(name)
        except Exception:
            continue
        info = {"name": name, "kind": s["kind"]}
        if s["kind"] == "kafka":
            c = s.get("connection") or {}
            info["partitions"] = discovery.topic_partitions(c.get("bootstrap") or env["kafka_bootstrap"], c.get("topic"))
        if s.get("materialize"):
            info["buckets"] = int(s["materialize"].get("buckets") or 4)
        out["sources"].append(info)
    if request.args.get("store"):
        try:
            out["store_buckets"] = int(reg().store(request.args["store"]).get("buckets") or 4)
        except Exception:
            pass
    try:
        out["slots_total"], out["slots_free"] = engine().slots()
    except Exception as e:
        out["slots_error"] = short_error(str(e))
    return jsonify(out)


@bp.get("/api/fl/topics")
@handle
def topics():
    return jsonify({"topics": discovery.list_topics(engine().env["kafka_bootstrap"])})


@bp.get("/api/fl/subjects")
@handle
def subjects():
    return jsonify({"subjects": discovery.list_subjects(engine().env["schema_registry_confluent_url"])})


# ── stores ───────────────────────────────────────────────────────────────────

def store_summary(st):
    feats = reg().features(st["name"])
    st["features"] = [{"name": f["name"], "mode": f["mode"], "outputs": [o["name"] for o in f["outputs"]],
                       "description": f.get("description"), "desired_state": f["desired_state"],
                       "tags": f.get("tags") or [], "owner": f.get("owner"),
                       "version": f["version"], "template": graph._template_label(f),
                       "status": engine().feature_status(f), "job_name": sqlgen.job_name(f),
                       "job_group": sqlgen.job_group(f),
                       "group_spec": sqlgen.group_signature(f) if sqlgen.job_group(f) else None} for f in feats]
    st["table"] = sqlgen.store_table(st)
    if st.get("history"):
        st["history_table"] = offline.history_table(st)
        st["history_job"] = offline.history_job_name(st)
        st["history_status"] = engine().job_status(st["history_job"])
    return st


@bp.get("/api/fl/stores")
@handle
def stores_list():
    return jsonify({"stores": [store_summary(s) for s in reg().stores()]})


@bp.get("/api/fl/stores/<name>")
@handle
def store_get(name):
    return jsonify(store_summary(reg().store(name)))


@bp.post("/api/fl/stores")
@handle
def store_create():
    st = reg().save_store(body(), create=True)
    return jsonify(store_summary(st)), 201


@bp.put("/api/fl/stores/<name>")
@handle
def store_update(name):
    b = body()
    b["name"] = name
    before = reg().store(name)
    st = reg().save_store(b)
    out = store_summary(st)
    # History switched on: start the copy job; switched off: stop it (the table is kept).
    if st.get("history") != bool(before.get("history")):
        try:
            if st.get("history"):
                out["history_deploy"] = engine().deploy("history", name)
            else:
                out["history_deploy"] = engine().stop(offline.history_job_name(st), savepoint=False)
        except (EngineError, GatewayError, requests.RequestException) as e:
            out["history_error"] = str(e)
    return jsonify(out)


@bp.post("/api/fl/stores/<name>/history/deploy")
@handle
def history_deploy(name):
    return jsonify(engine().deploy("history", name, restart=bool(body().get("restart"))))


@bp.post("/api/fl/stores/<name>/history/stop")
@handle
def history_stop(name):
    return jsonify(engine().stop(offline.history_job_name(reg().store(name)), savepoint=True))


@bp.delete("/api/fl/stores/<name>")
@handle
def store_delete(name):
    reg().delete_store(name)
    return jsonify({"deleted": name, "note": "the Fluss table is kept: drop it in the SQL editor if it is no longer needed"})


@bp.post("/api/fl/stores/<name>/ensure")
@handle
def store_ensure(name):
    return jsonify({"added": engine().ensure_store(name), "ddl": sqlgen.store_ddl(reg().store(name), reg().columns(name))})


@bp.get("/api/fl/stores/<name>/ddl")
@handle
def store_ddl(name):
    st = reg().store(name)
    return jsonify({"ddl": sqlgen.store_ddl(st, [c for c in st["columns"] if not c["deprecated"]])})


# ── features ─────────────────────────────────────────────────────────────────

def feature_detail(store, name):
    f = reg().feature(store, name)
    jn = sqlgen.job_name(f)
    f["job_name"] = jn
    f["status"] = engine().feature_status(f)
    f["deployments"] = reg().deployments(jn)
    f["template_label"] = graph._template_label(f)
    group = sqlgen.job_group(f)
    f["job_group"] = group
    members = reg().group_members(store, group) if group else []
    f["group_members"] = [{"name": m["name"], "outputs": [o["name"] for o in m["outputs"]],
                           "desired_state": m["desired_state"]} for m in members if m["name"] != name]
    try:
        if group:
            # The script the group's job runs with this feature in it.
            run = [m for m in members if m["desired_state"] == "running" or m["name"] == name]
            f["script"] = sqlgen.group_script(reg().store(store), group, run, engine().sources_by_name(), engine().env)
        else:
            f["script"] = engine().feature_script(store, name, f)
        f["script_error"] = None
    except sqlgen.DefinitionError as e:
        f["script"], f["script_error"] = None, str(e)
    return f


@bp.get("/api/fl/stores/<store>/features/<name>")
@handle
def feature_get(store, name):
    return jsonify(feature_detail(store, name))


@bp.post("/api/fl/stores/<store>/features")
@handle
def feature_create(store):
    b = body()
    b["store"] = store
    try:
        reg().feature(store, b.get("name"))
        raise Conflict(f"feature {b.get('name')} already exists in {store}")
    except NotFound:
        pass
    # Generate first: a definition that does not compile is not saved.
    sqlgen.feature_script(reg().store(store), {**b, "outputs": b.get("outputs") or []},
                          engine().sources_by_name(), engine().env)
    f, added = reg().save_feature(b, create=True)
    out = feature_detail(store, f["name"])
    out["added_columns"] = added
    if b.get("deploy"):
        out["deploy"] = engine().deploy("feature", f"{store}.{f['name']}")
    return jsonify(out), 201


@bp.put("/api/fl/stores/<store>/features/<name>")
@handle
def feature_update(store, name):
    b = body()
    b.update(store=store, name=name)
    sqlgen.feature_script(reg().store(store), b, engine().sources_by_name(), engine().env)
    f, added = reg().save_feature(b)
    out = feature_detail(store, name)
    out["added_columns"] = added
    return jsonify(out)


@bp.delete("/api/fl/stores/<store>/features/<name>")
@handle
def feature_delete(store, name):
    engine().delete_feature(store, name)
    return jsonify({"deleted": f"{store}.{name}",
                    "note": "its columns stay in the Fluss table (Fluss cannot drop a column), marked deprecated"})


def draft(store, name=None):
    """A feature definition from the request body (the wizard's unsaved state)."""
    b = body()
    b["store"] = store
    b.setdefault("name", name or "draft")
    b.setdefault("mode", "wizard")
    b.setdefault("outputs", [])
    return b


@bp.post("/api/fl/stores/<store>/sql")
@handle
def feature_sql(store):
    """The script an unsaved definition generates: the wizard shows it live."""
    f = draft(store)
    group = sqlgen.job_group(f)
    if group:
        # The group's job with this draft in it: the running members plus this one.
        others = [m for m in reg().group_members(store, group) if m["name"] != f["name"]]
        sqlgen.check_group(f, others)
        run = [m for m in others if m["desired_state"] == "running"] + [f]
        script = sqlgen.group_script(reg().store(store), group, run, engine().sources_by_name(), engine().env)
    else:
        script = sqlgen.feature_script(reg().store(store), f, engine().sources_by_name(), engine().env)
    return jsonify({"script": script, "job_name": sqlgen.job_name(f)})


@bp.post("/api/fl/stores/<store>/validate")
@handle
def feature_validate(store):
    return jsonify({"plan": engine().validate(draft(store))})


@bp.post("/api/fl/stores/<store>/preview")
@handle
def feature_preview(store):
    b = body()
    cols, rows = engine().preview(draft(store), int(b.get("limit", 20)), int(b.get("seconds", 20)))
    return jsonify({"columns": cols, "rows": rows})


@bp.post("/api/fl/stores/<store>/features/<name>/deploy")
@handle
def feature_deploy(store, name):
    b = body()
    restore = b.get("restore", "auto")
    return jsonify(engine().deploy("feature", f"{store}.{name}", restore=restore, restart=bool(b.get("restart"))))


@bp.post("/api/fl/stores/<store>/features/<name>/stop")
@handle
def feature_stop(store, name):
    return jsonify(engine().stop_feature(store, name, savepoint=body().get("savepoint", True)))


@bp.get("/api/fl/stores/<store>/features/<name>/versions")
@handle
def feature_versions(store, name):
    """Every saved definition of the feature, newest first, with the deploys of each."""
    f = reg().feature(store, name)
    deps = reg().deployments(sqlgen.job_name(f), limit=200)
    out = []
    for v in reg().feature_versions(store, name):
        out.append({"version": v["version"], "saved_at": v["saved_at"], "definition": v["definition"],
                    "current": v["version"] == f["version"],
                    "deployments": [{k: d[k] for k in ("id", "state", "started_at", "job_id")}
                                    for d in deps if d["version"] == v["version"]]})
    return jsonify({"versions": out})


_profiles = {}
PROFILE_TTL = 3600


@bp.get("/api/fl/stores/<store>/features/<name>/profile")
@handle
def feature_profile(store, name):
    """The feature's columns per day over the last ?days= days (default: the store's
    profile_days, else 14), from the store's history. Cached for an hour; ?refresh=1."""
    st = reg().store(store)
    days = check_profile_days(request.args.get("days"), st.get("profile_days") or 14)
    key = (store, name, days)
    hit = _profiles.get(key)
    if hit and time.time() - hit[0] < PROFILE_TTL and not request.args.get("refresh"):
        return jsonify({**hit[1], "cached_at": hit[0]})
    out = engine().profile(store, name, days)
    _profiles[key] = (time.time(), out)
    return jsonify({**out, "cached_at": _profiles[key][0]})


@bp.get("/api/fl/stores/<store>/features/<name>/deployments/<int:dep_id>")
@handle
def feature_deployment(store, name, dep_id):
    rows = reg().execute("SELECT * FROM deployments WHERE id = %s", [dep_id])
    if not rows:
        raise NotFound(f"no deployment {dep_id}")
    return jsonify(rows[0])


# ── everything ───────────────────────────────────────────────────────────────

@bp.get("/api/fl/overview")
@handle
def overview():
    e = engine()
    feats = reg().features()
    states = {}
    for f in feats:
        s = e.feature_status(f)["state"]
        states[s] = states.get(s, 0) + 1
    return jsonify({"sources": len(reg().sources()), "stores": len(reg().stores()), "features": len(feats),
                    "job_states": states, "flink_error": e.jobs_cache.get("error"), "last_error": e.last_error})


@bp.get("/api/fl/jobs")
@handle
def jobs():
    """Every Flink job the registry defines, with its state, and the Fluss databases the
    app writes to (install.sh waits on the first, uninstall.sh drops the second)."""
    e = engine()
    out = [{"name": n, "kind": k, "ref": r, "state": e.job_status(n)["state"]}
           for n, (k, r) in sorted(e.job_names().items())]
    dbs = {s["database"] for s in reg().stores()}
    dbs |= {s["materialize"]["database"] for s in reg().sources() if sqlgen.is_materialized(s)}
    return jsonify({"jobs": out, "databases": sorted(dbs)})


@bp.post("/api/fl/deploy-all")
@handle
def deploy_all():
    return jsonify(engine().deploy_all(body().get("features", "desired")))


@bp.get("/api/fl/export")
@handle
def export():
    return jsonify(reg().export())


def simple_mode(data):
    """No lake: sources are read directly, features that need history are left out. An HTTP
    source keeps its Fluss table (the only way it is read), untiered."""
    data = copy.deepcopy(data)
    for s in data.get("sources", []):
        if s.get("kind") == "http" and s.get("materialize"):
            s["materialize"] = {**s["materialize"], "tiering": False}
        else:
            s["materialize"] = None
    dropped = {(f["store"], o["name"]) for f in data.get("features", []) if (f.get("spec") or {}).get("history")
               for o in f.get("outputs") or []}
    data["features"] = [f for f in data.get("features", []) if not (f.get("spec") or {}).get("history")]
    for st in data.get("stores", []):
        gone = {c for s, c in dropped if s == st["name"]}
        keep = [e for e in st.get("expressions") or [] if not gone & set(fexpr.names(fexpr.parse(e["expr"])))]
        dropped |= {(st["name"], e["name"]) for e in st.get("expressions") or [] if e not in keep}
        st["expressions"] = keep
    for fs in data.get("feature_sets", []):
        fs["features"] = [r for r in fs.get("features") or [] if tuple(r.split(".", 1)) not in dropped]
    return data


@bp.post("/api/fl/import")
@handle
def import_():
    b = body()
    data = b.get("data") or b
    if b.get("simple"):
        data = simple_mode(data)
    report = reg().import_(data)
    if b.get("deploy"):
        report["deploy"] = engine().deploy_all("all")
    return jsonify(report)


# ── graphs (the interactive diagrams) ────────────────────────────────────────

def _graph(kind, a=None, b=None):
    if kind == "feature":
        reg().feature(a, b)
        return graph.build(reg(), [a], focus=(a, b))
    if kind == "source":
        reg().source(a)
        return graph.build(reg(), source=a)
    if kind == "store":
        reg().store(a)
        focus = request.args.get("focus")
        return graph.build(reg(), [a], focus=(a, focus) if focus else None)
    return graph.build(reg())


@bp.get("/api/fl/graph")
@handle
def graph_all():
    return jsonify(_graph("all"))


@bp.get("/api/fl/graph/source/<name>")
@handle
def graph_source(name):
    return jsonify(_graph("source", name))


@bp.get("/api/fl/graph/source/<name>/status")
@handle
def graph_source_status(name):
    return jsonify(graph.status(engine(), _graph("source", name)))


@bp.get("/api/fl/graph/store/<store>")
@handle
def graph_store(store):
    return jsonify(_graph("store", store))


@bp.get("/api/fl/graph/feature/<store>/<name>")
@handle
def graph_feature(store, name):
    return jsonify(_graph("feature", store, name))


class _DraftRegistry:
    """The registry, plus one unsaved feature: the wizard's live diagram."""

    def __init__(self, real, feature):
        self.real, self.f = real, feature

    def __getattr__(self, name):
        return getattr(self.real, name)

    def store(self, name):
        st = self.real.store(name)
        if name == self.f["store"]:
            have = {c["name"] for c in st["columns"]}
            st["columns"] = st["columns"] + [
                {"name": o["name"], "type": o.get("type", "STRING"), "role": o.get("role", "feature"),
                 "owner_feature": self.f["name"], "deprecated": False}
                for o in self.f.get("outputs") or [] if o.get("name") and o["name"] not in have]
        return st

    def features(self, store=None):
        out = [f for f in self.real.features(store)
               if not (f["store"] == self.f["store"] and f["name"] == self.f["name"])]
        if store in (None, self.f["store"]):
            out.append(self.f)
        return out


@bp.post("/api/fl/graph/draft/<store>")
@handle
def graph_draft(store):
    """The diagram of an unsaved feature (the wizard's body), with the store's other
    features collapsed. Nothing is generated or saved."""
    f = draft(store)
    f["outputs"] = [o for o in f.get("outputs") or [] if o.get("name")]
    return jsonify(graph.build(_DraftRegistry(reg(), f), [store], focus=(store, f["name"])))


@bp.get("/api/fl/graph/status")
@handle
def graph_status_all():
    return jsonify(graph.status(engine(), _graph("all"), metrics=request.args.get("metrics", "1") == "1"))


@bp.get("/api/fl/graph/store/<store>/status")
@handle
def graph_store_status(store):
    return jsonify(graph.status(engine(), _graph("store", store)))


@bp.get("/api/fl/graph/feature/<store>/<name>/status")
@handle
def graph_feature_status(store, name):
    return jsonify(graph.status(engine(), _graph("feature", store, name)))


# ── lake and lookup, for the diagram's panels ────────────────────────────────

@bp.get("/api/fl/lake/<kind>/<name>")
@handle
def lake_info(kind, name):
    """Iceberg snapshots of a tiered Fluss table (a source's, a store's or a store's history):
    `t$lake$snapshots`."""
    if kind == "store":
        st = reg().store(name)
        table = sqlgen.store_table(st)
    elif kind == "history":
        table = offline.history_table(reg().store(name))
    else:
        table = sqlgen.fluss_table(reg().source(name))
    db, tbl = table.split(".")[1:]
    session = open_session("fl-lake")
    try:
        for stmt in sqlgen.session_prelude(engine().env).split(";\n"):
            if stmt.strip():
                query_rows(session, stmt)
        query_rows(session, "SET 'execution.runtime-mode' = 'batch'")
        cols, rows = query_rows(session, f"SELECT * FROM fluss.`{db}`.`{tbl}$lake$snapshots`", timeout=90)
        return jsonify({"table": table, "columns": cols, "rows": rows[-20:]})
    finally:
        close_session(session)


@bp.get("/api/fl/lookup/<store>/<path:key>")
@handle
def lookup(store, key):
    """The lookup API, through this origin (the browser cannot call :9052 cross-origin)."""
    r = requests.get(f"{FEATURE_API}/v1/stores/{store}/{key}", params=request.args, headers=_api_key(), timeout=10)
    return jsonify(r.json() if r.text else {}), r.status_code


def _api_key():
    k = os.environ.get("FEATURE_API_KEY", "").strip()
    return {"X-API-Key": k} if k else {}


@bp.get("/api/fl/lookup-stats/<store>")
@handle
def lookup_stats(store):
    """The Lookup API's live numbers for a store: lookups/s, found %, freshness, checks."""
    try:
        r = requests.get(f"{FEATURE_API}/v1/stores/{store}/stats", headers=_api_key(), timeout=5)
        return jsonify(r.json() if r.text else {}), r.status_code
    except requests.RequestException as e:
        return jsonify({"error": f"Lookup API not reachable: {e}"}), 503


@bp.get("/api/fl/alerts")
@handle
def alerts():
    return jsonify({"alerts": reg().alerts(int(request.args.get("limit", 50))),
                    "webhook": bool(os.environ.get("ALERT_WEBHOOK_URL", "").strip())})


# ── feature sets ─────────────────────────────────────────────────────────────

@bp.get("/api/fl/sets")
@handle
def sets_list():
    return jsonify({"sets": reg().feature_sets()})


@bp.post("/api/fl/sets")
@handle
def set_create():
    return jsonify(reg().save_feature_set(body(), create=True)), 201


@bp.get("/api/fl/sets/<name>")
@handle
def set_get(name):
    fs = reg().feature_set(name)
    fs["versions"] = reg().feature_set_versions(name)
    return jsonify(fs)


@bp.put("/api/fl/sets/<name>")
@handle
def set_update(name):
    b = body()
    b["name"] = name
    reg().feature_set(name)
    return jsonify(reg().save_feature_set(b))


@bp.delete("/api/fl/sets/<name>")
@handle
def set_delete(name):
    reg().delete_feature_set(name)
    return jsonify({"deleted": name})


@bp.get("/api/fl/set-lookup/<name>/<path:key>")
@handle
def set_lookup(name, key):
    """The Lookup API's feature-set read, through this origin."""
    r = requests.get(f"{FEATURE_API}/v1/sets/{name}/{key}", params=request.args, headers=_api_key(), timeout=10)
    return jsonify(r.json() if r.text else {}), r.status_code
