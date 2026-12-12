"""The feature-lake application: a web SQL editor and a feature-store manager on top of
the Flink SQL Gateway, for the real-time feature store on Cloudera Base.

Two parts, one Flask app:

  - the feature store (featurelake/, pages /sources, /stores, /pipeline): a registry of
    sources, stores and features in PostgreSQL; a wizard and an expert (pure SQL) mode
    that generate each feature's Flink job; deploy, stop and redeploy with savepoints; and
    interactive data-flow diagrams with live job state. API under /api/fl/.

  - the SQL editor (/), a thin proxy in front of the Flink SQL Gateway (the browser cannot
    call the gateway directly: it sends no CORS headers). It backs the catalog browser
    (static/catalog.js) and the Job Catalog, and offers the reference SQL of flink_sql/
    (rendered by bin/render.sh into $SQL_DIR) as examples. Optionally (PRELOAD_DDL=true)
    it runs 01_sources_and_catalogs.sql into each new session first.

The gateway runs in front of the Flink YARN session (bin/flink-session.sh); the JobManager
REST API is FLINK_URL, and YARN's ResourceManager (YARN_RM_URL) is asked about the Fluss
tiering service, which runs as a YARN application of its own.
"""
import os
import re
import time

import requests
from flask import Flask, Response, jsonify, request, send_from_directory

from featurelake import api as featurelake_api
from featurelake.gateway import (GatewayError, flink, gw, ident, query_rows, result_path,
                                 split_statements)

YARN_RM = os.environ.get("YARN_RM_URL", "http://localhost:8088").rstrip("/")
SQL_DIR = os.environ.get("SQL_DIR", "/opt/feature-lake/sql")
PORT = int(os.environ.get("PORT", "8094"))
BUILTIN_CATALOG = "default_catalog"
PRELOAD_DDL = os.environ.get("PRELOAD_DDL", "false").lower() in ("1", "true", "yes")
# Complete mode (install.sh, MODE in feature-lake.env): Kafka is ingested into Fluss log
# tables, the lake and the tiering service exist. Simple mode has none of them.
LAKEHOUSE = os.environ.get("LAKEHOUSE", "1") == "1"

SOURCES_FILE = "01_sources_and_catalogs.sql"
STORE_FILE = "02_fluss_feature_store.sql"
INGEST_FILE = "03_ingest_to_fluss.sql"          # complete mode only, with the log tables
FEATURE_FILE = "08_add_feature_avg_stake.sql"   # the new feature, complete mode only
JOB_FILES = ([INGEST_FILE] if LAKEHOUSE else []) + [
    "04_cdc_dimensions.sql", "05_feature_calculations.sql", "06_risk_scoring_inference.sql"] + (
    [FEATURE_FILE] if LAKEHOUSE else [])
QUERIES_FILE = "07_analytics_and_monitoring.sql"

app = Flask(__name__, static_folder="static")
app.register_blueprint(featurelake_api.bp)


# ── The reference SQL of flink_sql/, offered as examples in the editor ─────────
# Without $SQL_DIR (local development) the editor simply has no examples.
def read_sql(rel):
    try:
        with open(os.path.join(SQL_DIR, rel)) as f:
            return f.read()
    except OSError:
        return ""


DDL = split_statements(read_sql(SOURCES_FILE))

# The files' section banners: `-- ── Title ─────`.
BANNER = re.compile(r"^-- ── (.+?)\s*─*\s*$")
PIPELINE_NAME = re.compile(r"SET\s+'pipeline\.name'\s*=\s*'([^']+)'", re.I)

# Appended to each job. The job's SET 'pipeline.name' is a session option, so without
# this every SELECT run afterwards would show up in the Flink UI under the job's name.
# The gateway runs without a checkpoint interval so interactive SELECTs stream at once
# (bin/flink-session.sh removes it from the gateway's conf), so each job the editor offers
# switches it on for itself, matching what bin/submit_sql.py gives the same job.
CHECKPOINTING = """-- Added by the editor: checkpoint this job like sql-client does (the gateway's default is off).
SET 'execution.checkpointing.interval' = '60s';
"""

RESET_NAME = """
-- Added by the editor: stop later statements in this session inheriting the job settings.
RESET 'pipeline.name';
RESET 'execution.checkpointing.interval';
"""


def load_sections(rel):
    """A SQL file cut at its `-- ── title` banners: [(title, body), ...]. Whatever comes
    before the first banner (the file's header box) is dropped."""
    sections, title, body = [], None, []
    for line in read_sql(rel).splitlines(keepends=True):
        m = BANNER.match(line)
        if m:
            if title:
                sections.append((title, "".join(body).strip() + "\n"))
            title, body = m.group(1), []
        elif title:
            body.append(line)
    if title:
        sections.append((title, "".join(body).strip() + "\n"))
    return sections


def section(rel, prefix):
    for title, body in load_sections(rel):
        if title.startswith(prefix):
            return f"-- {title}\n{body}"
    raise KeyError(f"no '{prefix}' section in {rel}")


# The Iceberg catalog (Hive Metastore) lives in 07; complete mode adds it to everything
# that stands in for `sql-client.sh --init`.
if LAKEHOUSE and DDL:
    DDL += split_statements(section(QUERIES_FILE, "Iceberg catalog"))

# Simple mode: the jobs' event views read the Kafka topics, not the Fluss log tables. The
# one FROM line each view has is swapped — the same swap as scripts/kafka-sources.sh,
# which bin/render.sh applies in simple mode; see 05_feature_calculations.sql.
KAFKA_SOURCE = (re.compile(r"FROM fluss\.betting\.(\w+) /\*\+ OPTIONS\('scan\.startup\.mode' = 'latest'\) \*/"),
                r"FROM \1_kafka /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */")


def event_source(sql):
    return sql if LAKEHOUSE else KAFKA_SOURCE[0].sub(KAFKA_SOURCE[1], sql)


def job_blocks(with_file=False):
    """Every job in the job files, in file order: [(pipeline.name, banner title, sql)].
    Each job sits in a banner section of its own holding exactly one SET 'pipeline.name'
    (and whatever it needs before it, such as a temporary view)."""
    jobs = []
    for rel in JOB_FILES:
        for title, body in load_sections(rel):
            m = PIPELINE_NAME.search(body)
            if m:
                body = event_source(body[:m.start()] + CHECKPOINTING + body[m.start():])
                job = (m.group(1), title, f"-- {title}\n{body}")
                jobs.append(job + (rel,) if with_file else job)
    return jobs


def create_table(name, rel=SOURCES_FILE):
    """One CREATE TABLE of a DDL file, with the comment lines just above it. 01 and 02
    group several tables under one banner, so a banner section is too coarse."""
    text = read_sql(rel)
    m = re.search(rf"^CREATE TABLE (?:IF NOT EXISTS )?{re.escape(name)} \(.*?^\);\n", text, re.S | re.M)
    if not m:
        raise KeyError(f"no CREATE TABLE {name} in {rel}")
    lines = text[:m.start()].splitlines()
    comments = []
    while lines and lines[-1].startswith("--") and not BANNER.match(lines[-1]):
        comments.insert(0, lines.pop())
    return "\n".join(comments + [m.group(0)])


def chunk_title(sql):
    """The first line of the last comment block before the first SQL line: the comment
    that describes this query, not a section introduction further up."""
    block, last = [], None
    for line in sql.splitlines():
        if line.startswith("--"):
            block.append(line[2:].strip())
        elif line.strip():
            return (block or [last])[0] if (block or last) else None
        else:
            if block:
                last = block[0]
            block = []
    return None


SET_STMT = re.compile(r"^\s*SET\s", re.I)
BATCH_MODE = re.compile(r"'execution\.runtime-mode'\s*=\s*'batch'", re.I)


def query_chunks(rel):
    """07's queries one by one: each statement with the comment lines above it, titled
    by the first of them. A SET before a query belongs to it (07 runs its point-in-time
    queries in batch mode), and a query run in batch mode is followed by the switch back
    to streaming, so picking one example never leaves the session in batch mode."""
    out = []
    for title, body in load_sections(rel):
        carry = ""
        for chunk in re.split(r";[ \t]*\n", body):
            stmts = split_statements(chunk)
            if not stmts:
                continue   # only comments (the section's trailing notes)
            chunk = chunk.strip() + ";\n"
            if SET_STMT.match(stmts[0]):
                carry += chunk
                continue
            sql = carry + chunk
            first = chunk_title(sql) or title
            if len(first) > 60:
                first = first[:57].rstrip() + "…"
            if BATCH_MODE.search(carry):
                sql += "SET 'execution.runtime-mode' = 'streaming';\n"
            out.append({"group": "Queries", "title": f"{title}: {first}", "sql": sql})
            carry = ""
    return out


def load_examples():
    if not read_sql(SOURCES_FILE):
        return []
    return _load_examples()


def _load_examples():
    """In pipeline order: the DDL files, then every job (one entry per pipeline.name),
    then 07's analytics queries one at a time. The new-feature walkthrough (08) comes
    last, as its own group: its ALTER, then its two jobs. Simple mode has no lake, so it
    leaves out 03, 07's lake queries and 08."""
    examples = [{"group": "DDL", "title": rel, "sql": read_sql(rel)} for rel in (SOURCES_FILE, STORE_FILE)]
    if LAKEHOUSE:
        examples.append({"group": "DDL", "title": f"{INGEST_FILE} — the Fluss log tables",
                         "sql": section(INGEST_FILE, "Event log tables")})
    jobs = [{"title": f"{name} — {title}", "sql": sql.rstrip() + "\n" + RESET_NAME, "rel": rel}
            for name, title, sql, rel in job_blocks(with_file=True)]
    examples += [{"group": "Jobs", **{k: j[k] for k in ("title", "sql")}} for j in jobs if j["rel"] != FEATURE_FILE]
    examples += [q for q in query_chunks(QUERIES_FILE)
                 if LAKEHOUSE or not q["title"].startswith(("Point-in-time", "Iceberg catalog", "Optional"))]
    if not LAKEHOUSE:
        return examples
    examples.append({"group": "Add a feature", "title": "Step 1 — ALTER TABLE: add avg_stake_7d",
                     "sql": alter_feature_sql()})
    examples += [{"group": "Add a feature", **{k: j[k] for k in ("title", "sql")}} for j in jobs if j["rel"] == FEATURE_FILE]
    return examples


def alter_feature_sql():
    return section(FEATURE_FILE, "Step 1")


def json_error(e, status=502):
    return jsonify({"error": str(e)}), status


# ── Pages ─────────────────────────────────────────────────────────────────────

def page(name):
    return send_from_directory(app.static_folder, name)


@app.route("/")
def index():
    return page("index.html")


@app.route("/sources")
@app.route("/sources/<name>")
def sources_page(name=None):
    return page("sources.html")


@app.route("/stores")
def stores_page():
    return page("stores.html")


@app.route("/stores/<store>")
def store_page(store):
    return page("store.html")


@app.route("/stores/<store>/features/<feature>")
def feature_page(store, feature):
    # "new" opens the wizard; any other name opens that feature.
    return page("feature.html")




@app.route("/sets")
@app.route("/sets/<name>")
def sets_page(name=None):
    # Feature sets: the columns one model reads, served and trained on together.
    return page("sets.html")


@app.route("/alerts")
def alerts_page():
    # Job alerts the reconciler raised: failed, lost, restarted, recovered.
    return page("alerts.html")


@app.route("/pipeline")
def pipeline_page():
    # Every store, source and feature job in one live diagram.
    return page("pipeline.html")


# The sidebar's Components links (shell.js): ports only, the browser adds its own host
# name (the node's FQDN is not what a browser outside the VPC reaches).
COMPONENTS = [
    ("Flink Web UI", "FLINK_REST_PORT", 18081, "/", "flink", "Running jobs, checkpoints, exceptions"),
    ("Grafana", "GRAFANA_PORT", 3000, "/", "chart", "Feature freshness, scores and job metrics"),
    ("Lookup API", "FEATURE_API_PORT", 9052, "/", "api", "GET /v1/stores/<store>/<key>"),
    ("MCP server", "MCP_PORT", 9053, "/health", "api", "Features and operations as tools for LLM agents: /mcp"),
    ("Outlier generator", "OUTLIERS_PORT", 9050, "/", "bolt", "Fire BOT, GEO and SPIKE players"),
    ("Load generator", "LOADGEN_PORT", 9054, "/", "load", "Raise the events per second of the Kafka sources"),
    ("Inference API", "INFERENCE_PORT", 9051, "/ui", "score", "Live risk scores of the betting demo"),
    ("Homepage", "HOMEPAGE_PORT", 8000, "/", "home", "Every URL of the demo"),
    ("Cloudera Manager", "CM_PORT", 7180, "/", "cloudera", "The cluster: services, roles, configuration"),
    ("Hue", "HUE_PORT", 8888, "/", "db", "Impala and Hive SQL over the Iceberg tables"),
    ("SMM", "SMM_PORT", 9991, "/", "kafka", "Streams Messaging Manager: Kafka topics and messages"),
    ("Schema Registry", "SCHEMA_REGISTRY_PORT", 7788, "/", "schema", "Avro schemas of the Kafka topics (bet_settlements-value)"),
    ("YARN", "YARN_RM_PORT", 8088, "/cluster", "yarn", "The session and the tiering service"),
]


@app.get("/api/config")
def config():
    links = [{"title": t, "port": int(os.environ.get(env) or port), "path": path, "icon": icon, "desc": desc}
             for t, env, port, path, icon, desc in COMPONENTS]
    return jsonify({"preloadDdl": PRELOAD_DDL, "lakehouse": LAKEHOUSE, "tiering": LAKEHOUSE, "links": links})


@app.post("/api/session")
def open_session():
    load_ddl = (request.get_json(silent=True) or {}).get("ddl", PRELOAD_DDL)
    try:
        session = gw("POST", "/v1/sessions", {"sessionName": "sql-editor"})["sessionHandle"]
        if load_ddl:
            for stmt in DDL:
                query_rows(session, stmt)
    except (GatewayError, requests.RequestException) as e:
        return json_error(f"could not open a session with the DDL loaded:\n{e}")
    return jsonify({"session": session, "ddl": len(DDL) if load_ddl else 0})


@app.post("/api/split")
def split():
    return jsonify({"statements": split_statements(request.get_json()["sql"])})


@app.post("/api/run/<session>")
def run(session):
    try:
        res = gw("POST", f"/v1/sessions/{session}/statements", {"statement": request.get_json()["sql"]})
    except (GatewayError, requests.RequestException) as e:
        return json_error(e, 400)
    return jsonify({"op": res["operationHandle"]})


@app.get("/api/result/<session>/<op>/<int:token>")
def result(session, op, token):
    try:
        res = gw("GET", result_path(session, op, token))
    except (GatewayError, requests.RequestException) as e:
        return json_error(e, 400)
    nxt = res.get("nextResultUri")
    return jsonify({
        "type": res.get("resultType"),
        "jobId": res.get("jobID"),
        "isQuery": res.get("isQueryResult"),
        "columns": [c["name"] for c in (res.get("results") or {}).get("columns", [])],
        "rows": (res.get("results") or {}).get("data", []),
        "next": int(nxt.split("/result/")[1].split("?")[0]) if nxt else None,
    })


# Close, not cancel: a streaming SELECT's operation is FINISHED as soon as its job is
# submitted, so /cancel refuses it ("Failed to convert the Operation Status from
# FINISHED to CANCELED"). Closing releases the result fetcher, which cancels the job.
@app.post("/api/cancel/<session>/<op>")
def cancel(session, op):
    try:
        gw("DELETE", f"/v1/sessions/{session}/operations/{op}/close")
    except (GatewayError, requests.RequestException) as e:
        return json_error(e)
    return jsonify({})


@app.post("/api/heartbeat/<session>")
def heartbeat(session):
    try:
        gw("POST", f"/v1/sessions/{session}/heartbeat")
    except (GatewayError, requests.RequestException) as e:
        return json_error(e, 410)
    return jsonify({})


@app.post("/api/close/<session>")
def close(session):
    try:
        gw("DELETE", f"/v1/sessions/{session}")
    except (GatewayError, requests.RequestException):
        pass  # already gone — nothing to do
    return Response(status=204)


# ── Catalog browser ───────────────────────────────────────────────────────────
#
# Runs SHOW / DESCRIBE in the browser's own session, so the tree also shows that
# session's in-memory tables (bets, players_cdc, ...), which no other session can see.





@app.get("/api/catalog/<session>/current")
def catalog_current(session):
    """The session's current catalog and database: what an unqualified name in a DDL
    statement resolves against, so the browser knows which tree level it changed."""
    try:
        _, c = query_rows(session, "SHOW CURRENT CATALOG")
        _, d = query_rows(session, "SHOW CURRENT DATABASE")
    except (GatewayError, requests.RequestException) as e:
        return json_error(e)
    return jsonify({"catalog": c[0][0], "database": d[0][0]})


@app.get("/api/catalog/<session>/structure")
def catalog_structure(session):
    """One table's columns (DESCRIBE) and its DDL (SHOW CREATE), for the structure
    dialog. SHOW CREATE TABLE refuses a view, so a view falls back to SHOW CREATE VIEW."""
    c, d, t = (request.args.get(k) for k in ("catalog", "database", "table"))
    if not (c and d and t):
        return json_error("catalog, database and table are required", 400)
    try:
        names, rows = query_rows(session, f"DESCRIBE {ident(c, d, t)}")
        kind, ddl = "table", None
        try:
            _, out = query_rows(session, f"SHOW CREATE TABLE {ident(c, d, t)}")
        except GatewayError:
            kind = "view"
            _, out = query_rows(session, f"SHOW CREATE VIEW {ident(c, d, t)}")
        ddl = out[0][0] if out else None
    except (GatewayError, requests.RequestException) as e:
        return json_error(e)
    return jsonify({"kind": kind, "columns": [dict(zip(names, r)) for r in rows], "ddl": ddl})


@app.get("/api/catalog/<session>")
def catalog(session):
    """No arguments: the catalogs. ?catalog=: its databases. + &database=: its tables and
    views. + &table=: that table's columns, as DESCRIBE reports them."""
    c, d, t = (request.args.get(k) for k in ("catalog", "database", "table"))
    try:
        if not c:
            _, rows = query_rows(session, "SHOW CATALOGS")
            return jsonify({"items": [{"name": r[0]} for r in rows]})
        if not d:
            _, rows = query_rows(session, f"SHOW DATABASES IN {ident(c)}")
            return jsonify({"items": [{"name": r[0]} for r in rows]})
        if not t:
            # Views included: SHOW TABLES lists both. (USE would change the session's
            # current database.)
            _, rows = query_rows(session, f"SHOW TABLES IN {ident(c, d)}")
            return jsonify({"items": sorted(({"name": r[0]} for r in rows), key=lambda i: i["name"])})
        columns, rows = query_rows(session, f"DESCRIBE {ident(c, d, t)}")
        return jsonify({"items": [dict(zip(columns, r)) for r in rows]})
    except (GatewayError, requests.RequestException) as e:
        return json_error(e)

ACTIVE = {"CREATED", "INITIALIZING", "RUNNING", "RESTARTING", "FAILING", "CANCELLING", "RECONCILING"}

# ── The tiering service: a YARN application of its own ───────────────────────
# On the cluster the Fluss tiering service is not a job of the feature store's session:
# cloudera-ce-aws (or install.sh, if it is missing) submits it to YARN as the application
# fluss-tiering-service, as the flink user. The editor only reports it; starting it needs
# sudo, so the Start button explains how instead.
TIERING_APP = "fluss-tiering-service"
TIERING_START = ("sudo -u flink flink run -m yarn-cluster -d -ynm fluss-tiering-service "
                 "-yt /opt/feature-lake/avro-lib "
                 "/opt/cloudera/parcels/FLINK/lib/flink/opt/fluss-flink-tiering-1.0.0.jar ... "
                 "(or rerun ./install.sh, which submits it when it is missing)")


def tiering_available():
    return True


_tiering_cache = {"at": 0.0, "app": None}


def tiering_app():
    """The running (or starting) tiering application from the ResourceManager, or None.

    Matched by name, or (CSA names per-job apps "Flink per-job cluster") by the Flink job
    it runs, "Fluss Lake Tiering Service ...". Cached for 20 s: the pipeline page polls."""
    if time.time() - _tiering_cache["at"] < 20:
        return _tiering_cache["app"]
    r = requests.get(f"{YARN_RM}/ws/v1/cluster/apps", params={"states": "NEW,SUBMITTED,ACCEPTED,RUNNING"},
                     timeout=10)
    r.raise_for_status()
    apps = sorted(((r.json().get("apps") or {}).get("app")) or [], key=lambda a: -a.get("startedTime", 0))
    found = None
    for a in apps:
        if a.get("name") == TIERING_APP:
            found = a
            break
        if a.get("applicationType") != "Apache Flink" or a.get("state") != "RUNNING":
            continue
        try:
            jobs = requests.get(f"{YARN_RM}/proxy/{a['id']}/jobs/overview", timeout=5).json().get("jobs", [])
        except (requests.RequestException, ValueError):
            continue
        if any(j.get("name", "").startswith("Fluss Lake Tiering Service") and j.get("state") not in ("FAILED", "CANCELED", "FINISHED")
               for j in jobs):
            found = a
            break
    _tiering_cache.update(at=time.time(), app=found)
    return found


def tiering_status():
    app_ = tiering_app()
    return {
        "available": True,
        "deployed": True,
        "job": {"id": app_["id"], "state": app_["state"], "url": app_.get("trackingUrl")} if app_ else None,
    }


@app.get("/api/tiering")
def tiering_get():
    try:
        return jsonify(tiering_status())
    except requests.RequestException as e:
        return json_error(f"could not reach the YARN ResourceManager: {e}")


@app.post("/api/tiering/deploy")
def tiering_deploy():
    return tiering_get()


@app.post("/api/tiering/start")
def tiering_start():
    try:
        status = tiering_status()
    except requests.RequestException as e:
        return json_error(f"could not reach the YARN ResourceManager: {e}")
    if status["job"]:
        return jsonify(status)
    return json_error("The tiering service runs as its own YARN application, submitted as the flink "
                      f"user. On the node: {TIERING_START}", 409)


# Which tables a job writes, from its plan: shown in the catalog panel's Job Catalog.
SINK_FULL = re.compile(r"Sink\(table=\[([^\]]+)\]")
plan_sinks = {}


def job_sinks(jid):
    if jid not in plan_sinks:
        nodes = flink("GET", f"/jobs/{jid}/plan").get("plan", {}).get("nodes", [])
        text = " ".join(n.get("description", "") for n in nodes)
        plan_sinks[jid] = [s.replace("`", "") for s in SINK_FULL.findall(text)]
    return plan_sinks[jid]


def active_jobs():
    """Flink jobs that are up."""
    return [j for j in flink("GET", "/jobs/overview").get("jobs", [])
            if j["state"] in ACTIVE and j["state"] != "CANCELLING"]

# The data probe's jobs (want_probe): SELECT 1 FROM <table> LIMIT 1, as Flink names them.
PROBE_JOB = re.compile(r"\s*SELECT 1\s+FROM\b.*(FETCH NEXT 1 ROWS ONLY|LIMIT 1)\s*$", re.S | re.I)


@app.get("/api/jobs")
def jobs_list():
    """Every Flink job, newest first, for the catalog panel's Job Catalog: a pipeline job
    (with the table it writes, read from its plan) or an interactive query."""
    try:
        jobs = flink("GET", "/jobs/overview").get("jobs", [])
    except (GatewayError, requests.RequestException) as e:
        return json_error(f"could not reach the Flink JobManager: {e}")
    out = []
    for j in sorted(jobs, key=lambda j: j.get("start-time", 0), reverse=True):
        name, state = j["name"], j["state"]
        if PROBE_JOB.match(name):
            continue   # the pipeline page's own "does this table return a row?" checks
        kind = "query" if name.lstrip().upper().startswith("SELECT") else "job"
        sinks = []
        if kind == "job" and state in ACTIVE:
            try:
                sinks = job_sinks(j["jid"])
            except (GatewayError, requests.RequestException):
                pass
        out.append({"jid": j["jid"], "name": " ".join(name.split()), "state": state, "kind": kind,
                    "sinks": sinks, "start": j.get("start-time"), "duration": j.get("duration"),
                    "active": state in ACTIVE})
    return jsonify({"jobs": out})


@app.post("/api/jobs/<jid>/cancel")
def job_cancel(jid):
    try:
        flink("PATCH", f"/jobs/{jid}?mode=cancel")
    except (GatewayError, requests.RequestException) as e:
        return json_error(e)
    return jsonify({})


@app.get("/api/examples")
def examples():
    return jsonify(load_examples())

featurelake_api.init()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
