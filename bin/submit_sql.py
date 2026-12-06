#!/usr/bin/env python3
"""Submit the feature store's Flink SQL through the SQL Gateway, idempotently.

What `sql-client.sh --init 01_sources_and_catalogs.sql -f <file>` does in the Docker
version, against the YARN session's SQL Gateway instead:

    submit_sql.py run 02_fluss_feature_store.sql 03_ingest_to_fluss.sql ...
    submit_sql.py run --only risk-score-log-postgres 06_risk_scoring_inference.sql
    submit_sql.py cancel risk-scoring-kafka
    submit_sql.py wait jobA-cdc-dimensions jobB1-bet-velocity ...
    submit_sql.py jobs
    submit_sql.py exec "DROP DATABASE IF EXISTS fluss.betting CASCADE"

`run` opens one gateway session, runs 01 (the init file) in it, switches checkpointing on
(the gateway's own default is off, so interactive SELECTs in the SQL editor stream at once),
then runs each file statement by statement. `--only a,b` submits only the jobs with those
pipeline.names (DDL still runs; install.sh uses it for the scoring jobs, now that the app
deploys the features). A job whose pipeline.name is already running
in the session cluster is skipped, so rerunning install.sh never deploys a job twice.

Settings come from the environment (install.sh exports them from feature-lake.env):
GATEWAY_URL, FLINK_URL, SQL_DIR.
"""
import os
import re
import sys
import time

import requests

GATEWAY = os.environ.get("GATEWAY_URL", "http://localhost:8083").rstrip("/")
FLINK = os.environ.get("FLINK_URL", "").rstrip("/")
SQL_DIR = os.environ.get("SQL_DIR", "/opt/feature-lake/sql")
INIT_FILE = "01_sources_and_catalogs.sql"
CHECKPOINT_INTERVAL = os.environ.get("CHECKPOINT_INTERVAL", "60s")
# A job not to deploy while its successor runs: 08 replaces the scorer of 06 with v2.
SUPERSEDED_BY = {"risk-scoring-kafka": "risk-scoring-kafka-v2"}
ACTIVE = {"CREATED", "INITIALIZING", "RUNNING", "RESTARTING", "RECONCILING"}

STATEMENT_SET = re.compile(r"\s*EXECUTE\s+STATEMENT\s+SET\s+BEGIN\b", re.I)
PIPELINE_NAME = re.compile(r"^\s*SET\s+'pipeline\.name'\s*=\s*'([^']+)'", re.I)
DML = re.compile(r"^\s*(INSERT\b|EXECUTE\s+STATEMENT\s+SET\b)", re.I)


def split_statements(sql):
    """Split a script on `;`, dropping comments, keeping hints and string literals intact,
    and keeping `EXECUTE STATEMENT SET BEGIN ... END;` as one statement (same scanner as
    sql-editor/app.py)."""
    out, buf, i, n = [], [], 0, len(sql)
    while i < n:
        c = sql[i]
        if c in ("'", "`", '"'):
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            buf.append(sql[i:j + 1])
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
        elif sql.startswith("/*+", i):
            j = sql.find("*/", i + 3)
            j = n if j < 0 else j + 2
            buf.append(sql[i:j])
            i = j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            i = n if j < 0 else j + 2
        elif c == ";":
            stmt = "".join(buf)
            if STATEMENT_SET.match(stmt) and not re.search(r"\bEND\s*$", stmt, re.I):
                buf.append(c)
            else:
                out.append(stmt)
                buf = []
            i += 1
        else:
            buf.append(c)
            i += 1
    out.append("".join(buf))
    return [s.strip() for s in out if s.strip()]


class SqlError(Exception):
    pass


def gw(method, path, body=None):
    r = requests.request(method, GATEWAY + path, json=body, timeout=120)
    if r.status_code >= 400:
        try:
            errors = r.json().get("errors") or [r.text]
        except ValueError:
            errors = [r.text]
        raise SqlError("\n".join(e for e in errors if e != "Internal server error.") or r.text)
    return r.json() if r.text else {}


def execute(session, sql, timeout=300):
    """Run one statement and wait for its operation to finish. Returns the result rows."""
    op = gw("POST", f"/v1/sessions/{session}/statements", {"statement": sql})["operationHandle"]
    path = f"/v2/sessions/{session}/operations/{op}/result/0?rowFormat=JSON"
    rows, deadline = [], time.time() + timeout
    try:
        while path:
            res = gw("GET", path)
            rows += [r.get("fields") for r in (res.get("results") or {}).get("data", [])]
            if res.get("resultType") == "EOS":
                break
            if time.time() > deadline:
                raise SqlError(f"timed out after {timeout}s")
            if res.get("resultType") == "NOT_READY":
                time.sleep(0.5)
            path = res.get("nextResultUri")
    finally:
        try:
            gw("DELETE", f"/v1/sessions/{session}/operations/{op}/close")
        except (SqlError, requests.RequestException):
            pass
    return rows


def flink_jobs():
    if not FLINK:
        return []
    r = requests.get(FLINK + "/jobs/overview", timeout=30)
    r.raise_for_status()
    return r.json().get("jobs", [])


def running_names():
    return {j["name"] for j in flink_jobs() if j["state"] in ACTIVE}


def first_line(sql):
    return " ".join(sql.split())[:90]


def run(args):
    only, files = None, list(args)
    if files[:1] == ["--only"]:
        only, files = set(files[1].split(",")), files[2:]
    session = gw("POST", "/v1/sessions", {"sessionName": "feature-lake-install"})["sessionHandle"]
    rel = INIT_FILE
    try:
        with open(os.path.join(SQL_DIR, INIT_FILE)) as f:
            for stmt in split_statements(f.read()):
                execute(session, stmt)
        execute(session, f"SET 'execution.checkpointing.interval' = '{CHECKPOINT_INTERVAL}'")
        for rel in files:
            print(f"--- {rel}")
            with open(os.path.join(SQL_DIR, rel)) as f:
                statements = split_statements(f.read())
            name = None
            for stmt in statements:
                m = PIPELINE_NAME.match(stmt)
                if m:
                    name = m.group(1)
                if DML.match(stmt):
                    if only is not None and name not in only:
                        continue
                    live = running_names()
                    if name in live:
                        print(f"    skip  {name}: already running")
                        continue
                    if SUPERSEDED_BY.get(name) in live:
                        print(f"    skip  {name}: {SUPERSEDED_BY[name]} runs instead")
                        continue
                    rows = execute(session, stmt)
                    jid = rows[0][0] if rows and rows[0] else "?"
                    print(f"    job   {name}  ({jid})")
                    continue
                try:
                    execute(session, stmt)
                except SqlError as e:
                    # 08 adds avg_stake_7d once; on a rerun the column is already there.
                    if stmt.upper().startswith("ALTER TABLE") and "exist" in str(e).lower():
                        print(f"    skip  {first_line(stmt)}: column exists")
                        continue
                    raise
                if not stmt.upper().startswith(("SET", "RESET")):
                    print(f"    ok    {first_line(stmt)}")
    except SqlError as e:
        sys.exit(f"ERROR in {rel}:\n{e}")
    finally:
        try:
            gw("DELETE", f"/v1/sessions/{session}")
        except (SqlError, requests.RequestException):
            pass


def exec_sql(statements):
    """Run statements in a session initialised with 01 (used by uninstall.sh)."""
    session = gw("POST", "/v1/sessions", {"sessionName": "feature-lake-exec"})["sessionHandle"]
    try:
        with open(os.path.join(SQL_DIR, INIT_FILE)) as f:
            for stmt in split_statements(f.read()):
                execute(session, stmt)
        for sql in statements:
            for stmt in split_statements(sql):
                for row in execute(session, stmt):
                    print("    " + " | ".join(str(v) for v in row))
                print(f"    ok    {first_line(stmt)}")
    except SqlError as e:
        sys.exit(f"ERROR: {e}")
    finally:
        try:
            gw("DELETE", f"/v1/sessions/{session}")
        except (SqlError, requests.RequestException):
            pass


def cancel(names):
    for j in flink_jobs():
        if j["name"] in names and j["state"] in ACTIVE:
            requests.patch(f"{FLINK}/jobs/{j['jid']}?mode=cancel", timeout=30).raise_for_status()
            print(f"    cancelled {j['name']} ({j['jid']})")


def wait(names, timeout=600):
    deadline = time.time() + timeout
    while True:
        states = {}
        for j in flink_jobs():
            if j["name"] in names and (j["state"] in ACTIVE or j["name"] not in states):
                states[j["name"]] = j["state"]
        missing = [n for n in names if states.get(n) != "RUNNING"]
        if not missing:
            print(f"    all {len(names)} jobs RUNNING")
            return
        if time.time() > deadline:
            sys.exit("ERROR: not RUNNING after %ds: %s" % (
                timeout, ", ".join(f"{n} ({states.get(n, 'absent')})" for n in missing)))
        time.sleep(5)


def jobs():
    for j in sorted(flink_jobs(), key=lambda j: j.get("start-time", 0)):
        print(f"{j['state']:<10} {j['jid']}  {j['name']}")


if __name__ == "__main__":
    commands = {"run": run, "cancel": cancel, "wait": wait, "exec": exec_sql, "jobs": lambda _: jobs()}
    if len(sys.argv) < 2 or sys.argv[1] not in commands:
        sys.exit(__doc__)
    commands[sys.argv[1]](sys.argv[2:])
