"""Deploys, stops and tracks the feature store's Flink jobs.

Every job runs in the YARN session behind the SQL Gateway (bin/flink-session.sh). A job
is deployed from a fresh gateway session: its generated script (sqlgen.py) is run
statement by statement; the final INSERT (or STATEMENT SET) returns the job id. Each
deployment is recorded in the registry, with the savepoint it was stopped with and the
latest retained checkpoint, so `deploy_all` can bring every job back after the session is
restarted, from where it left off.

Two kinds of jobs:
  feature   fl-<store>-<feature>   writes the feature's columns of the store
  ingest    fl-ingest-<source>     copies a Kafka/CDC source into its Fluss table
"""
import getpass
import os
import re
import shutil
import subprocess
import threading
import time
import zlib

import requests

from . import sqlgen
from .gateway import (GatewayError, close_session, collect_rows, flink, open_session, query_rows,
                      short_error, split_statements)

ACTIVE = {"CREATED", "INITIALIZING", "RUNNING", "RESTARTING", "FAILING", "CANCELLING", "RECONCILING"}
CHECKPOINT_INTERVAL = os.environ.get("CHECKPOINT_INTERVAL", "60s")
LAKE_PATH = os.environ.get("LAKE_WAREHOUSE_PATH", "/warehouse/tablespace/external/hive")


def env_config():
    sr = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:7788").rstrip("/")
    return {
        "kafka_bootstrap": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "fluss_bootstrap": os.environ.get("FLUSS_BOOTSTRAP", "localhost:9123"),
        "schema_registry_url": sr,
        # Cloudera Schema Registry's Confluent-compatible API, what Flink's avro-confluent
        # format speaks.
        "schema_registry_confluent_url": os.environ.get("SCHEMA_REGISTRY_CONFLUENT_URL", sr + "/api/v1/confluent"),
    }


class EngineError(Exception):
    pass


class Engine:
    def __init__(self, registry, env=None):
        self.reg = registry
        self.env = env or env_config()
        self.lock = threading.RLock()       # one deploy/stop at a time
        self.jobs_cache = {"at": 0.0, "jobs": []}
        self.acl_done = set()
        self.last_error = None

    # ── Flink state ──────────────────────────────────────────────────────────

    def flink_jobs(self, max_age=3):
        """/jobs/overview, cached for a few seconds: pages poll it."""
        if time.time() - self.jobs_cache["at"] > max_age:
            try:
                self.jobs_cache = {"at": time.time(), "jobs": flink("GET", "/jobs/overview").get("jobs", []),
                                   "error": None}
            except (GatewayError, requests.RequestException) as e:
                self.jobs_cache = {"at": time.time(), "jobs": [], "error": str(e)}
        return self.jobs_cache["jobs"]

    def slots(self):
        """(total, available) task slots of the Flink session."""
        o = flink("GET", "/overview")
        return int(o.get("slots-total", 0)), int(o.get("slots-available", 0))

    def job_slots(self, jid):
        """Slots a running job holds: its widest operator (slot sharing puts one subtask of
        every operator in a slot)."""
        try:
            return max((v.get("parallelism", 1) for v in flink("GET", f"/jobs/{jid}").get("vertices", [])), default=1)
        except (GatewayError, requests.RequestException):
            return 1

    def check_slots(self, name, runtime, live):
        """Refuse a deployment whose parallelism the session can't host, instead of a job
        that waits for slots and fails after the resource timeout."""
        need = sqlgen.parallelism(runtime)
        try:
            total, free = self.slots()
        except (GatewayError, requests.RequestException):
            return   # Flink unreachable: the submission says so itself
        if live:
            free += self.job_slots(live["jid"])
        if need > free:
            raise EngineError(f"{name} needs {need} task slots (parallelism {need}) but the Flink session has "
                              f"{free} free of {total}: lower its parallelism, or stop another job")

    def active_job(self, name):
        live = [j for j in self.flink_jobs(0) if j["name"] == name and j["state"] in ACTIVE]
        return max(live, key=lambda j: j.get("start-time", 0)) if live else None

    def job_status(self, name):
        """The job's current Flink state and its latest deployment."""
        dep = self.reg.latest_deployment(name)
        jobs = [j for j in self.flink_jobs() if j["name"] == name]
        live = [j for j in jobs if j["state"] in ACTIVE]
        cur = max(live or jobs, key=lambda j: j.get("start-time", 0)) if (live or jobs) else None
        state = cur["state"] if cur else ("STOPPED" if dep and dep["state"] == "STOPPED" else "NOT_DEPLOYED" if not dep else "LOST")
        return {"job_name": name, "state": state, "job_id": cur["jid"] if cur else (dep or {}).get("job_id"),
                "start_time": cur.get("start-time") if cur else None,
                "deployment": dep and {k: dep[k] for k in ("id", "version", "state", "error", "savepoint", "checkpoint",
                                                           "started_at", "updated_at")}}

    # ── DDL ──────────────────────────────────────────────────────────────────

    def _session(self, name):
        session = open_session(name)
        prelude = split_statements(sqlgen.session_prelude(self.env))
        for stmt in prelude:
            query_rows(session, stmt)
        return session

    def ensure_store(self, store_name):
        """Create the store's Fluss table, then add every registry column it lacks."""
        store = self.reg.store(store_name)
        cols = [c for c in store["columns"]]
        session = self._session(f"fl-ddl-{store_name}")
        try:
            query_rows(session, f"CREATE DATABASE IF NOT EXISTS fluss.{store['database']}")
            query_rows(session, sqlgen.store_ddl(store, cols).rstrip().rstrip(";"))
            _, rows = query_rows(session, f"DESCRIBE {sqlgen.store_table(store)}")
            have = {r[0] for r in rows}
            added = []
            for c in cols:
                if c["name"] not in have:
                    query_rows(session, sqlgen.add_column_ddl(store, c).rstrip().rstrip(";"))
                    added.append(c["name"])
        except GatewayError as e:
            raise EngineError(f"could not create or alter {sqlgen.store_table(store)}: {short_error(str(e))}")
        finally:
            close_session(session)
        if store.get("tiering"):
            self.ensure_lake_acls(store["database"])
        return added

    def ensure_materialized(self, source_name):
        src = self.reg.source(source_name)
        if not sqlgen.is_materialized(src):
            return
        session = self._session(f"fl-ddl-{source_name}")
        try:
            query_rows(session, f"CREATE DATABASE IF NOT EXISTS fluss.{src['materialize']['database']}")
            query_rows(session, sqlgen.materialized_ddl(src).rstrip().rstrip(";"))
        except GatewayError as e:
            raise EngineError(f"could not create {sqlgen.fluss_table(src)}: {short_error(str(e))}")
        finally:
            close_session(session)
        if src["materialize"].get("tiering"):
            self.ensure_lake_acls(src["materialize"]["database"])

    def ensure_lake_acls(self, database):
        """The Fluss servers create the Iceberg tables as fluss:hive, mode 660/770; the
        tiering service runs as flink and the Flink session (union reads) as this user. A
        default ACL on the database directory lets both read every file tiering writes.
        Best effort: only on the node (hdfs on the PATH, passwordless sudo)."""
        if database in self.acl_done or not shutil.which("hdfs"):
            return
        me = getpass.getuser()
        acl = f"user:flink:rwx,user:{me}:r-x,default:user:flink:rwx,default:user:{me}:r-x"
        path = f"{LAKE_PATH}/{database}.db"
        try:
            subprocess.run(["sudo", "-n", "-u", "hdfs", "hdfs", "dfs", "-setfacl", "-R", "-m", acl, path],
                           check=True, capture_output=True, timeout=120)
            self.acl_done.add(database)
        except (subprocess.SubprocessError, OSError) as e:
            self.last_error = f"could not set HDFS ACLs on {path}: {e}"

    # ── scripts ──────────────────────────────────────────────────────────────

    def sources_by_name(self):
        return {s["name"]: s for s in self.reg.sources()}

    def feature_script(self, store_name, feature_name, feature=None):
        store = self.reg.store(store_name)
        feature = feature or self.reg.feature(store_name, feature_name)
        return sqlgen.feature_script(store, feature, self.sources_by_name(), self.env)

    # ── deploy / stop ────────────────────────────────────────────────────────

    def _submit(self, name, script, restore=None):
        """Run a job's script in a fresh session. Returns the new job id."""
        session = open_session(name)
        try:
            stmts = split_statements(script)
            query_rows(session, f"SET 'execution.checkpointing.interval' = '{CHECKPOINT_INTERVAL}'")
            if restore:
                query_rows(session, f"SET 'execution.savepoint.path' = '{restore}'")
                # A changed query may drop an operator: allow its state to be left behind.
                query_rows(session, "SET 'execution.savepoint.ignore-unclaimed-state' = 'true'")
            job_id = None
            for stmt in stmts:
                _, rows = query_rows(session, stmt, timeout=300)
                if re.match(r"\s*(INSERT|EXECUTE\s+STATEMENT\s+SET)\b", stmt, re.I):
                    job_id = rows[0][0] if rows and rows[0] else None
            if not job_id:
                raise EngineError(f"{name}: the script submitted no job")
            return job_id
        finally:
            close_session(session)

    def deploy(self, kind, ref, restore="auto", restart=False):
        """Deploy a feature (ref = "store.feature") or an ingest job (ref = source name).

        restore: "auto" resumes from the last savepoint or retained checkpoint of the same
        version, None starts fresh, or a path. A running job is left alone unless restart."""
        with self.lock:
            if kind == "feature":
                store_name, fname = ref.split(".", 1)
                feature = self.reg.feature(store_name, fname)
                name, version = sqlgen.job_name(feature), feature["version"]
                for s in sqlgen.feature_sources(feature):
                    src = self.reg.source(s)
                    if sqlgen.is_materialized(src) and not sqlgen.reads_direct(feature, src):
                        self.ensure_materialized(s)
                self.ensure_store(store_name)
                script = self.feature_script(store_name, fname, feature)
                runtime = sqlgen.feature_runtime(feature)
            elif kind == "ingest":
                src = self.reg.source(ref)
                if not sqlgen.is_materialized(src):
                    raise EngineError(f"source {ref} is not materialized into Fluss: nothing to ingest")
                self.ensure_materialized(ref)
                script = sqlgen.ingest_script(src, self.env)
                runtime = sqlgen.ingest_runtime(src)
                # A changed source definition is a new version: it starts without the old
                # state, and resumes from the Kafka offsets committed under its group. Its
                # runtime settings (parallelism, checkpoints) don't make a new version.
                name = sqlgen.ingest_job_name(src)
                version = zlib.crc32(sqlgen.without_runtime(script).encode()) & 0x7FFFFFFF
            else:
                raise EngineError(f"unknown job kind {kind}")

            live = self.active_job(name)
            last = self.reg.latest_deployment(name)
            if live:
                if not restart and last and last.get("version") == version and last.get("job_id") == live["jid"]:
                    return {"job_name": name, "job_id": live["jid"], "skipped": "already running"}
                if not restart:
                    raise EngineError(f"{name} is running an older version: stop it or redeploy")
                self.check_slots(name, runtime, live)    # before stopping it: its slots count as free
                self.stop(name, savepoint=True)
                last = self.reg.latest_deployment(name)
            else:
                self.check_slots(name, runtime, None)
            path = None
            # Same version, or only the runtime settings changed (e.g. a new parallelism):
            # resume from the last savepoint or checkpoint.
            same = last and (last.get("version") == version or
                             (last.get("script") and sqlgen.without_runtime(last["script"]) == sqlgen.without_runtime(script)))
            if restore == "auto" and same:
                path = last.get("savepoint") or last.get("checkpoint")
            elif restore not in ("auto", None):
                path = restore
            dep = self.reg.add_deployment({"job_name": name, "kind": kind, "ref": ref, "version": version,
                                           "script": script, "state": "SUBMITTING", "savepoint": None})
            try:
                job_id = self._submit(name, script, path)
            except (GatewayError, EngineError, requests.RequestException) as e:
                msg = short_error(str(e))
                if path:
                    # The state may be gone (a deleted checkpoint dir) or incompatible: say so.
                    msg = f"restoring from {path} failed: {msg}"
                self.reg.update_deployment(dep["id"], state="FAILED", error=msg)
                raise EngineError(f"{name}: {msg}")
            self.reg.update_deployment(dep["id"], state="SUBMITTED", job_id=job_id, error=None)
            if kind == "feature":
                self.reg.set_desired(store_name, fname, "running")
            self.jobs_cache["at"] = 0
            return {"job_name": name, "job_id": job_id, "restored_from": path}

    def stop(self, name, savepoint=True, timeout=120):
        """Stop a job with a savepoint (kept for the next deploy), or cancel it."""
        with self.lock:
            live = self.active_job(name)
            dep = self.reg.latest_deployment(name)
            location = None
            if live:
                if savepoint:
                    try:
                        trig = flink("POST", f"/jobs/{live['jid']}/stop", json={"drain": False})["request-id"]
                        deadline = time.time() + timeout
                        while time.time() < deadline:
                            res = flink("GET", f"/jobs/{live['jid']}/savepoints/{trig}")
                            if res.get("status", {}).get("id") == "COMPLETED":
                                op = res.get("operation") or {}
                                if op.get("failure-cause"):
                                    raise EngineError(short_error(str(op["failure-cause"].get("stack-trace", op["failure-cause"]))))
                                location = op.get("location")
                                break
                            time.sleep(1)
                        else:
                            raise EngineError(f"no savepoint after {timeout}s")
                    except (GatewayError, EngineError, requests.RequestException) as e:
                        # A job that cannot savepoint (e.g. failing) is cancelled instead.
                        self.last_error = f"{name}: savepoint failed ({e}); cancelled"
                        flink("PATCH", f"/jobs/{live['jid']}?mode=cancel")
                else:
                    flink("PATCH", f"/jobs/{live['jid']}?mode=cancel")
            if dep:
                self.reg.update_deployment(dep["id"], state="STOPPED", savepoint=location or dep.get("savepoint"))
            self.jobs_cache["at"] = 0
            return {"job_name": name, "savepoint": location, "was_running": bool(live)}

    def stop_feature(self, store, feature, savepoint=True):
        f = self.reg.feature(store, feature)
        self.reg.set_desired(store, feature, "stopped")
        return self.stop(sqlgen.job_name(f), savepoint)

    def delete_feature(self, store, feature):
        f = self.reg.feature(store, feature)
        self.stop(sqlgen.job_name(f), savepoint=False)
        self.reg.delete_feature(store, feature)

    # ── everything at once ───────────────────────────────────────────────────

    def deploy_all(self, features="desired"):
        """Create every store and materialized table, then deploy every ingest job and
        every feature that should run (features="all": every feature, e.g. after an import)
        that is not running. Used by install.sh and after a session restart."""
        report = {"stores": {}, "ingest": {}, "features": {}, "errors": {}}
        for st in self.reg.stores():
            try:
                report["stores"][st["name"]] = {"added": self.ensure_store(st["name"])}
            except EngineError as e:
                report["errors"][st["name"]] = str(e)
        for src in self.reg.sources():
            if sqlgen.is_materialized(src):
                try:
                    report["ingest"][src["name"]] = self.deploy("ingest", src["name"])
                except (EngineError, GatewayError, requests.RequestException) as e:
                    report["errors"][f"ingest {src['name']}"] = str(e)
        for f in self.reg.features():
            if features != "all" and f["desired_state"] != "running":
                continue
            ref = f"{f['store']}.{f['name']}"
            try:
                report["features"][ref] = self.deploy("feature", ref)
            except (EngineError, GatewayError, requests.RequestException) as e:
                report["errors"][ref] = str(e)
        return report

    def job_names(self):
        names = {}
        for src in self.reg.sources():
            if sqlgen.is_materialized(src):
                names[sqlgen.ingest_job_name(src)] = ("ingest", src["name"])
        for f in self.reg.features():
            names[sqlgen.job_name(f)] = ("feature", f"{f['store']}.{f['name']}")
        return names

    # ── validation and preview ───────────────────────────────────────────────

    def _preview_setup(self, feature):
        store = self.reg.store(feature["store"])
        return sqlgen.preview_query(store, feature, self.sources_by_name(), self.env)

    def validate(self, feature):
        """Plan the feature's query (EXPLAIN) without running it. Returns the plan."""
        store = self.reg.store(feature["store"])
        sources = self.sources_by_name()
        script = sqlgen.feature_script(store, feature, sources, self.env)   # raises DefinitionError
        session = open_session("fl-validate")
        try:
            if feature.get("mode") == "sql" and sqlgen.expert(store, feature)[1]:
                # A full script: run its setup, EXPLAIN each INSERT as written.
                plans = []
                for stmt in split_statements(script):
                    if re.match(r"\s*(INSERT|EXECUTE\s+STATEMENT\s+SET)\b", stmt, re.I):
                        plans.append(query_rows(session, f"EXPLAIN PLAN FOR {stmt}")[1][0][0])
                    elif not re.match(r"\s*SET\s+'pipeline", stmt, re.I):
                        query_rows(session, stmt)
                return "\n\n".join(plans)
            setup, select = self._preview_setup(feature)
            for stmt in split_statements(setup):
                query_rows(session, stmt)
            return query_rows(session, f"EXPLAIN PLAN FOR {select}")[1][0][0]
        except GatewayError as e:
            raise EngineError(short_error(str(e)))
        finally:
            close_session(session)

    def preview(self, feature, limit=20, seconds=20):
        setup, select = self._preview_setup(feature)
        session = open_session("fl-preview")
        try:
            for stmt in split_statements(setup):
                query_rows(session, stmt)
            return collect_rows(session, select, limit, seconds)
        except GatewayError as e:
            raise EngineError(short_error(str(e)))
        finally:
            close_session(session)

    def sample_source(self, source_name, limit=10, seconds=15):
        """A few live rows of a source, read the way a feature reads it (<name>_live)."""
        src = self.reg.source(source_name)
        session = self._session("fl-sample")
        try:
            if not sqlgen.fluss_table(src):
                query_rows(session, sqlgen.source_ddl(src, "fl-sample", self.env).rstrip().rstrip(";"))
            hist = "" if src["kind"].startswith("cdc_") else sqlgen.startup_hint(src, False)
            return collect_rows(session, f"SELECT * FROM {sqlgen.relation(src)}{hist}", limit, seconds)
        except GatewayError as e:
            raise EngineError(short_error(str(e)))
        finally:
            close_session(session)

    # ── reconciler ───────────────────────────────────────────────────────────

    def reconcile_once(self):
        """Record each job's state and its latest retained checkpoint in the registry."""
        jobs = self.flink_jobs(0)
        if self.jobs_cache.get("error"):
            return
        by_name = {}
        for j in jobs:
            if j["state"] in ACTIVE or j["name"] not in by_name:
                by_name[j["name"]] = j
        for name in self.job_names():
            dep = self.reg.latest_deployment(name)
            if not dep or dep["state"] in ("STOPPED", "FAILED", "SUBMITTING"):
                continue
            j = by_name.get(name)
            if not j or j["jid"] != dep["job_id"]:
                if dep["state"] != "LOST":
                    self.reg.update_deployment(dep["id"], state="LOST")
                continue
            fields = {}
            if j["state"] != dep["state"]:
                fields["state"] = j["state"]
            if j["state"] == "RUNNING":
                try:
                    cp = (flink("GET", f"/jobs/{j['jid']}/checkpoints", timeout=10).get("latest") or {}).get("completed") or {}
                    if cp.get("external_path") and cp["external_path"] != dep.get("checkpoint"):
                        fields["checkpoint"] = cp["external_path"]
                except (GatewayError, requests.RequestException):
                    pass
            if j["state"] == "FAILED":
                try:
                    exc = flink("GET", f"/jobs/{j['jid']}/exceptions", timeout=10)
                    fields["error"] = short_error(str((exc.get("root-exception") or "")))
                except (GatewayError, requests.RequestException):
                    pass
            if fields:
                self.reg.update_deployment(dep["id"], **fields)

    def start_reconciler(self, every=10):
        def loop():
            while True:
                try:
                    self.reconcile_once()
                except Exception as e:   # never let the loop die
                    self.last_error = f"reconciler: {e}"
                time.sleep(every)
        threading.Thread(target=loop, daemon=True, name="featurelake-reconciler").start()

    # ── metrics for the diagram ──────────────────────────────────────────────

    def job_metrics(self, job_id):
        """Records in/out per second, backpressure and checkpoint age of a running job."""
        out = {"records_in_per_s": None, "records_out_per_s": None, "backpressure": None, "checkpoint_age_s": None}
        try:
            detail = flink("GET", f"/jobs/{job_id}", timeout=10)
            vertices = detail.get("vertices", [])
            if vertices:
                # The job reads in at its first vertex (the sources) and writes out at its
                # last (the Fluss sink): per-second rates summed over subtasks.
                src_v, sink_v = vertices[0], vertices[-1]

                def rate(v, metric):
                    rows = flink("GET", f"/jobs/{job_id}/vertices/{v['id']}/subtasks/metrics",
                                 params={"get": metric, "agg": "sum"}, timeout=10)
                    return sum(float(r.get("sum", 0)) for r in rows) if isinstance(rows, list) and rows else None

                out["records_in_per_s"] = rate(src_v, "numRecordsOutPerSecond")
                out["records_out_per_s"] = rate(sink_v, "numRecordsInPerSecond")
                bp = flink("GET", f"/jobs/{job_id}/vertices/{src_v['id']}/backpressure", timeout=10)
                out["backpressure"] = bp.get("backpressureLevel") or bp.get("backpressure-level")
            cps = flink("GET", f"/jobs/{job_id}/checkpoints", timeout=10)
            last = ((cps.get("latest") or {}).get("completed") or {}).get("latest_ack_timestamp")
            if last:
                out["checkpoint_age_s"] = max(0, int(time.time() - last / 1000))
        except (GatewayError, requests.RequestException, ValueError, TypeError):
            pass
        return out
