"""Deploys, stops and tracks the feature store's Flink jobs.

Every job runs in the YARN session behind the SQL Gateway (bin/flink-session.sh). A job
is deployed from a fresh gateway session: its generated script (sqlgen.py) is run
statement by statement; the final INSERT (or STATEMENT SET) returns the job id. Each
deployment is recorded in the registry, with the savepoint it was stopped with and the
latest retained checkpoint, so `deploy_all` can bring every job back after the session is
restarted, from where it left off.

Three kinds of streaming jobs:
  feature   fl-<store>-<feature>   writes the feature's columns of the store
  ingest    fl-ingest-<source>     copies a Kafka/CDC source into its Fluss table
  history   fl-history-<store>     appends every change of the store to <store>__history
                                   (the offline store, tiered to Iceberg; offline.py)

and batch jobs, run on demand over the history: daily profiles (the Trend tab). A batch job
needs a free task slot.
"""
import datetime
import getpass
import os
import re
import shutil
import subprocess
import threading
import time
import zlib

import requests

from . import offline, sqlgen
from .gateway import (GatewayError, close_session, collect_rows, flink, open_session, query_rows,
                      short_error, split_statements)

ACTIVE = {"CREATED", "INITIALIZING", "RUNNING", "RESTARTING", "FAILING", "CANCELLING", "RECONCILING"}
CHECKPOINT_INTERVAL = os.environ.get("CHECKPOINT_INTERVAL", "60s")
LAKE_PATH = os.environ.get("LAKE_WAREHOUSE_PATH", "/warehouse/tablespace/external/hive")


def env_config():
    sr = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:7788").rstrip("/")
    return {
        "kafka_bootstrap": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        # complete mode has the Iceberg lake: histories are tiered to it
        "lake": os.environ.get("MODE", "complete") != "simple",
        "fluss_bootstrap": os.environ.get("FLUSS_BOOTSTRAP", "localhost:9123"),
        "schema_registry_url": sr,
        # Cloudera Schema Registry's Confluent-compatible API, what Flink's avro-confluent
        # format speaks.
        "schema_registry_confluent_url": os.environ.get("SCHEMA_REGISTRY_CONFLUENT_URL", sr + "/api/v1/confluent"),
    }


def _epoch_ms(iso):
    try:
        return int(datetime.datetime.strptime(iso, "%Y-%m-%dT%H:%M:%SZ")
                   .replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)
    except (TypeError, ValueError):
        return int(time.time() * 1000)


class EngineError(Exception):
    pass


class Engine:
    def __init__(self, registry, env=None):
        self.reg = registry
        self.env = env or env_config()
        self.lock = threading.RLock()       # one deploy/stop at a time
        self.history_columns, self.history_missing = {}, {}   # per store, from ensure_store
        self.jobs_cache = {"at": 0.0, "jobs": []}
        self.acl_done = set()
        self.last_error = None
        self.alerted = {}      # job name -> the state last alerted ("ok" once recovered)
        self.restarts = {}     # job id -> numRestarts last seen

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
        if total == 0:
            return   # a new YARN session: its TaskManager starts with the first job
        # On a multi-node cluster YARN starts more TaskManagers as jobs ask for slots, up to
        # FLINK_MAX_SLOTS (install.sh sets it from the NodeManagers' memory).
        cap = int(os.environ.get("FLINK_MAX_SLOTS") or 0)
        grow = ""
        if cap > total:
            free, total, grow = free + cap - total, cap, " (counting the TaskManagers YARN can still add)"
        if live:
            free += self.job_slots(live["jid"])
        if need > free:
            raise EngineError(f"{name} needs {need} task slots (parallelism {need}) but the Flink session has "
                              f"{free} free of {total}{grow}: lower its parallelism, or stop another job")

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

    def feature_status(self, f):
        """A feature's job status. A stopped member of a job group whose job still runs
        for the other members is STOPPED, not the group job's state."""
        st = self.job_status(sqlgen.job_name(f))
        if sqlgen.job_group(f) and f.get("desired_state") != "running" and st["state"] in ACTIVE:
            st = {**st, "state": "STOPPED", "group_state": st["state"]}
        return st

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
        lake = store.get("tiering") or (store.get("history") and self.env.get("lake"))
        if lake:
            # Before the DDL: adding a column makes the Fluss coordinator read the Iceberg
            # table's metadata, which the tiering service (flink) last wrote.
            self.ensure_lake_acls(store["database"])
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
            if store.get("history"):
                query_rows(session, offline.history_ddl(store, cols, self.env.get("lake")).rstrip().rstrip(";"))
                _, rows = query_rows(session, f"DESCRIBE {offline.history_table(store)}")
                have = {r[0] for r in rows}
                missing = []
                for c in offline.store_columns(store, cols):
                    if c["name"] not in have:
                        try:
                            query_rows(session, offline.history_add_column_ddl(store, c).rstrip().rstrip(";"))
                            have.add(c["name"])
                        except GatewayError as e:
                            # The history is a copy: a column it can't take (Fluss could not
                            # alter its lake table) must not stop the feature. It is copied
                            # without that column, and the reason is reported.
                            missing.append(c["name"])
                            self.last_error = (f"{offline.history_table(store)}: could not add column {c['name']} "
                                               f"(the history is kept without it): {short_error(str(e))}")
                self.history_columns[store_name] = have
                self.history_missing[store_name] = missing
        except GatewayError as e:
            raise EngineError(f"could not create or alter {sqlgen.store_table(store)}: {short_error(str(e))}")
        finally:
            close_session(session)
        if lake:
            self.acl_done.discard(store["database"])         # again, for tables just created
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
        default ACL on the database directory lets each read every file the others write:
        the Fluss coordinator too, which reads the table's metadata (written by flink) to
        add a column. Best effort: only on the node (hdfs on the PATH, passwordless sudo)."""
        if database in self.acl_done or not shutil.which("hdfs"):
            return
        me = getpass.getuser()
        acl = ",".join(f"{d}user:{u}" for d in ("", "default:")
                       for u in ("flink:rwx", "fluss:rwx", f"{me}:r-x"))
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
            # HTTP sources reference their secrets as ${ENV}: filled here only, so the stored
            # and displayed scripts never hold them.
            if "'http-scan'" in script:
                from . import httpsource
                script = httpsource.resolve(script)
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
            group = None
            if kind == "feature":
                store_name, fname = ref.split(".", 1)
                feature = self.reg.feature(store_name, fname)
                name, version = sqlgen.job_name(feature), feature["version"]
                for s in sqlgen.feature_sources(feature):
                    src = self.reg.source(s)
                    if sqlgen.is_materialized(src) and not sqlgen.reads_direct(feature, src):
                        self.ensure_materialized(s)
                added = self.ensure_store(store_name)
                group = sqlgen.job_group(feature)
                if group:
                    # A job group: one job for every running member, plus this one. A new or
                    # removed member changes the query, so the running job is replaced.
                    members = [m for m in self.reg.group_members(store_name, group)
                               if m["desired_state"] == "running" or m["name"] == fname]
                    script = sqlgen.group_script(self.reg.store(store_name), group, members,
                                                 self.sources_by_name(), self.env)
                    version = zlib.crc32(sqlgen.without_runtime(script).encode()) & 0x7FFFFFFF
                    live = self.active_job(name)
                    last = self.reg.latest_deployment(name)
                    if live and not (last and last.get("version") == version and last.get("job_id") == live["jid"]):
                        restart = True
                    # The members' solo jobs, when they ran alone before joining the group:
                    # otherwise two jobs would write the same column.
                    for m in members:
                        solo = f"fl-{store_name}-{m['name']}"
                        if self.active_job(solo):
                            self.stop(solo, savepoint=True)
                else:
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
            elif kind == "history":
                store = self.reg.store(ref)
                if not store.get("history"):
                    raise EngineError(f"store {ref} keeps no history: turn it on in its settings")
                self.ensure_store(ref)
                store = self.reg.store(ref)
                # Only the columns its table has (see ensure_store).
                have = self.history_columns.get(ref)
                hcols = [c for c in store["columns"] if have is None or c["name"] in have]
                script = offline.history_script(store, hcols, self.env)
                runtime = {}
                name = offline.history_job_name(store)
                version = zlib.crc32(script.encode()) & 0x7FFFFFFF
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
            if kind == "history" and not path and last:
                # New columns: a new query, so no state to restore. Start from just before
                # the old copy stopped; the overlap is dropped by (key, log_offset).
                script = offline.history_script(store, hcols, self.env,
                                                start_ms=_epoch_ms(last.get("updated_at")) - 60_000)
            dep = self.reg.add_deployment({"job_name": name, "kind": "group" if group else kind,
                                           "ref": f"{store_name}.{group}" if group else ref, "version": version,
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
            out = {"job_name": name, "job_id": job_id, "restored_from": path}
            if group:
                out["job_group"] = group
                out["members"] = [m["name"] for m in members]
            if kind == "feature":
                # A feature that left a group still has its column in the old group's job.
                synced = self.sync_groups(store_name, skip=name)
                if synced:
                    out["groups"] = synced
            if kind == "feature" and added:
                out["history"] = self.refresh_history(store_name)
                gone = [c for c in self.history_missing.get(store_name) or [] if c in added]
                if gone:
                    out["history_warning"] = (f"the history table could not take {', '.join(gone)}: Fluss failed to "
                                              f"alter its Iceberg table, so the history is kept without it (see Alerts / last error)")
            return out

    def refresh_history(self, store_name):
        """After new store columns: redeploy the store's history job so it copies them too.
        Best effort: a failure is reported, the feature's deployment stands."""
        store = self.reg.store(store_name)
        name = offline.history_job_name(store)
        if not store.get("history") or not self.active_job(name):
            return None
        try:
            return self.deploy("history", store_name, restart=True)
        except (EngineError, GatewayError, requests.RequestException) as e:
            self.last_error = f"{name}: {e}"
            return {"error": str(e)}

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
        """Stop a feature. A member of a job group leaves the group's job: the job is
        redeployed with the other running members, or stopped when it was the last one."""
        with self.lock:
            f = self.reg.feature(store, feature)
            self.reg.set_desired(store, feature, "stopped")
            group = sqlgen.job_group(f)
            if not group:
                return self.stop(sqlgen.job_name(f), savepoint)
            out = self._sync_group(store, group, savepoint=savepoint)
            out["job_group"] = group
            return out

    def delete_feature(self, store, feature):
        with self.lock:
            f = self.reg.feature(store, feature)
            if sqlgen.job_group(f):
                self.stop_feature(store, feature, savepoint=True)
            else:
                self.stop(sqlgen.job_name(f), savepoint=False)
            self.reg.delete_feature(store, feature)

    def _sync_group(self, store, group, savepoint=True):
        """Make a group's job match its running members: redeploy it, or stop it."""
        name = sqlgen.group_job_name(store, group)
        running = [m for m in self.reg.group_members(store, group) if m["desired_state"] == "running"]
        if not running:
            return self.stop(name, savepoint)
        out = self.deploy("feature", f"{store}.{running[0]['name']}")
        return {"job_name": name, "redeployed": out, "members": [m["name"] for m in running]}

    def sync_groups(self, store, skip=None):
        """Redeploy or stop every running group job of a store whose members changed
        (a feature left the group or stopped). Returns {job name: what was done}."""
        prefix = f"fl-{store}-g-"
        out = {}
        for j in self.flink_jobs(0):
            name = j["name"]
            if j["state"] not in ACTIVE or not name.startswith(prefix) or name == skip or name in out:
                continue
            group = name[len(prefix):]
            running = [m for m in self.reg.group_members(store, group) if m["desired_state"] == "running"]
            if running:
                members = sqlgen.group_script(self.reg.store(store), group, running, self.sources_by_name(), self.env)
                version = zlib.crc32(sqlgen.without_runtime(members).encode()) & 0x7FFFFFFF
                last = self.reg.latest_deployment(name)
                if last and last.get("version") == version:
                    continue
            try:
                out[name] = self._sync_group(store, group)
            except (EngineError, GatewayError, requests.RequestException, sqlgen.DefinitionError) as e:
                out[name] = {"error": str(e)}
        return out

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
        report["history"] = {}
        for st in self.reg.stores():
            if st.get("history") and st["name"] not in report["errors"]:
                try:
                    report["history"][st["name"]] = self.deploy("history", st["name"])
                except (EngineError, GatewayError, requests.RequestException) as e:
                    report["errors"][f"history {st['name']}"] = str(e)
        for src in self.reg.sources():
            if sqlgen.is_materialized(src):
                try:
                    report["ingest"][src["name"]] = self.deploy("ingest", src["name"])
                except (EngineError, GatewayError, requests.RequestException) as e:
                    report["errors"][f"ingest {src['name']}"] = str(e)
        done = set()
        for f in self.reg.features():
            if features != "all" and f["desired_state"] != "running":
                continue
            ref = f"{f['store']}.{f['name']}"
            group = sqlgen.job_group(f)
            if group:
                # One deploy per group, with every member that should run.
                if sqlgen.job_name(f) in done:
                    report["features"][ref] = {"job_name": sqlgen.job_name(f), "skipped": "deployed with its job group"}
                    continue
                done.add(sqlgen.job_name(f))
                if features == "all":
                    for m in self.reg.group_members(f["store"], group):
                        self.reg.set_desired(f["store"], m["name"], "running")
            try:
                report["features"][ref] = self.deploy("feature", ref)
            except (EngineError, GatewayError, requests.RequestException, sqlgen.DefinitionError) as e:
                report["errors"][ref] = str(e)
        return report

    def job_names(self):
        names = {}
        for src in self.reg.sources():
            if sqlgen.is_materialized(src):
                names[sqlgen.ingest_job_name(src)] = ("ingest", src["name"])
        for f in self.reg.features():
            group = sqlgen.job_group(f)
            names[sqlgen.job_name(f)] = ("group", f"{f['store']}.{group}") if group else ("feature", f"{f['store']}.{f['name']}")
        for st in self.reg.stores():
            if st.get("history"):
                names[offline.history_job_name(st)] = ("history", st["name"])
        return names

    # ── batch: profiles over the history ─────────────────────────────────

    def need_slot(self, what):
        try:
            total, free = self.slots()
        except (GatewayError, requests.RequestException):
            return
        if free < 1 and total:
            raise EngineError(f"{what} needs a free task slot, and all {total} of the Flink session are taken: "
                              "stop a job or lower a parallelism, or raise taskmanager.numberOfTaskSlots")

    def batch_session(self, name):
        session = self._session(name)
        query_rows(session, "SET 'execution.runtime-mode' = 'batch'")
        query_rows(session, "SET 'parallelism.default' = '1'")
        return session

    def profile(self, store_name, feature_name, days):
        """Per day for the last `days` days (today included): the feature's columns' row
        versions, nulls, min, mean and max, from the store's history."""
        store = self.reg.store(store_name)
        feature = self.reg.feature(store_name, feature_name)
        if not store.get("history"):
            raise EngineError(f"store {store_name} keeps no history: turn it on in its settings")
        cols = [c for c in store["columns"] if c["owner_feature"] == feature_name and not c["deprecated"]]
        since = datetime.date.today() - datetime.timedelta(days=days - 1)
        sql = offline.profile_select(store, cols, since)
        self.need_slot("the profile")
        session = self.batch_session(f"fl-profile-{store_name}")
        try:
            names, rows = query_rows(session, sql, timeout=600)
        finally:
            close_session(session)
        expects = {o["name"]: o.get("expect") for o in feature.get("outputs") or [] if o.get("expect")}
        return {"store": store_name, "feature": feature_name, "days": days, "since": since.isoformat(),
                "columns": [{"name": c["name"], "type": c["type"], "expect": expects.get(c["name"]),
                             "numeric": bool(offline.NUMERIC.match(c["type"]))} for c in cols],
                "rows": sorted([dict(zip(names, r)) for r in rows], key=lambda r: str(r["day"])), "sql": sql}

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
                self.check_alert(name, dep, "LOST")
                continue
            self.check_alert(name, dep, j["state"], self.restarts_of(j) if j["state"] == "RUNNING" else None)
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

    # ── alerts ───────────────────────────────────────────────────────────────
    # A job that fails, is lost, restarts, or comes back raises one alert per change: kept in
    # the registry (the Alerts page) and POSTed to ALERT_WEBHOOK_URL when set (Slack-style JSON).

    # CANCELED: cancelled outside the app (its own Stop marks the deployment STOPPED, never checked).
    BAD = {"FAILED": "error", "FAILING": "error", "LOST": "error", "CANCELED": "error", "RESTARTING": "warn"}

    def restarts_of(self, j):
        try:
            m = flink("GET", f"/jobs/{j['jid']}/metrics?get=numRestarts", timeout=10)
            return int(float(m[0]["value"])) if m else None
        except (GatewayError, requests.RequestException, KeyError, ValueError, IndexError, TypeError):
            return None

    def check_alert(self, name, dep, state, restarts=None):
        prev = self.alerted.get(name, "ok")
        if state in self.BAD:
            if prev != state:
                self.alerted[name] = state
                msg = {"LOST": "is not running in Flink any more (lost)", "RESTARTING": "is restarting",
                       "FAILED": "failed", "FAILING": "is failing",
                       "CANCELED": "was cancelled outside the app (Flink UI or REST)"}[state]
                err = dep.get("error") if state in ("FAILED", "FAILING") else None
                self.alert(self.BAD[state], name, dep, state, f"{name} {msg}" + (f": {err[:300]}" if err else ""))
            return
        if state == "RUNNING":
            jid = dep.get("job_id")
            seen = self.restarts.get(jid)
            if restarts is not None:
                self.restarts[jid] = restarts
                if seen is not None and restarts > seen:
                    self.alert("warn", name, dep, "RESTARTED", f"{name} restarted {restarts - seen} time"
                               f"{'s' if restarts - seen > 1 else ''} ({restarts} since it was deployed)")
            if prev != "ok":
                self.alerted[name] = "ok"
                self.alert("info", name, dep, "RUNNING", f"{name} is running again (was {prev.lower()})")

    def alert(self, level, name, dep, state, message):
        url, sent = os.environ.get("ALERT_WEBHOOK_URL", "").strip(), False
        if url:
            icon = {"error": ":red_circle:", "warn": ":warning:", "info": ":large_green_circle:"}[level]
            try:
                requests.post(url, json={"text": f"{icon} FeatureLake: {message}", "level": level, "job": name,
                                         "state": state, "ref": dep.get("ref")}, timeout=5).raise_for_status()
                sent = True
            except requests.RequestException as e:
                self.last_error = f"alert webhook: {e}"
        try:
            self.reg.add_alert({"level": level, "job_name": name, "kind": dep.get("kind"), "ref": dep.get("ref"),
                                "state": state, "message": message, "sent": sent})
        except Exception as e:      # an alert must never break the reconciler
            self.last_error = f"alert: {e}"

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
