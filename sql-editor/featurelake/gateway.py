"""Flink SQL Gateway and JobManager REST helpers, shared by the SQL editor (app.py) and the
feature-store engine (engine.py).

GATEWAY_URL is the SQL Gateway in front of the YARN session (bin/flink-session.sh) and
FLINK_URL the session's JobManager REST endpoint.
"""
import json
import os
import re
import time

import requests

GATEWAY = os.environ.get("GATEWAY_URL", "http://localhost:8083").rstrip("/")
FLINK = os.environ.get("FLINK_URL", "http://localhost:18081").rstrip("/")


class GatewayError(Exception):
    pass


STATEMENT_SET = re.compile(r"\s*EXECUTE\s+STATEMENT\s+SET\s+BEGIN\b", re.I)


def split_statements(sql):
    """Split a script into statements on `;`, dropping comments.

    A character scanner rather than str.split: string literals can hold `;` or `--`,
    and 01_sources_and_catalogs.sql puts `--` comments inside WITH (...) clauses.
    An `EXECUTE STATEMENT SET BEGIN ... END;` stays one statement: the `;` after each
    INSERT inside it does not end it. Hints (`/*+ ... */`) are kept: dropping one would
    silently run a different query.
    """
    out, buf, i, n = [], [], 0, len(sql)
    while i < n:
        c = sql[i]
        if c in ("'", "`", '"'):
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:  # doubled quote is an escape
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


def error_text(text):
    """The gateway returns {"errors": ["Internal server error.", "<stack trace>"]}."""
    try:
        errors = json.loads(text).get("errors") or [text]
    except ValueError:
        errors = [text]
    return "\n".join(e for e in errors if e != "Internal server error.") or text


def short_error(text):
    """The useful line of a Flink stack trace: the last 'Caused by', else the first line."""
    causes = re.findall(r"Caused by: ([^\n]+)", text)
    line = causes[-1] if causes else text.strip().splitlines()[0] if text.strip() else text
    return line[:500]


def gw(method, path, body=None, timeout=60):
    r = requests.request(method, GATEWAY + path, json=body, timeout=timeout)
    if r.status_code >= 400:
        raise GatewayError(error_text(r.text))
    return r.json() if r.text else {}


def result_path(session, op, token=0):
    return f"/v2/sessions/{session}/operations/{op}/result/{token}?rowFormat=JSON"


def open_session(name):
    return gw("POST", "/v1/sessions", {"sessionName": name})["sessionHandle"]


def close_session(session):
    try:
        gw("DELETE", f"/v1/sessions/{session}")
    except (GatewayError, requests.RequestException):
        pass


def query_rows(session, sql, timeout=60):
    """Run one statement and return (columns, rows). For bounded statements only; an
    INSERT returns its job id as the single row."""
    op = gw("POST", f"/v1/sessions/{session}/statements", {"statement": sql})["operationHandle"]
    path, rows, columns, deadline = result_path(session, op), [], [], time.time() + timeout
    try:
        while path:
            res = gw("GET", path)
            if res.get("resultType") == "EOS":
                break
            if time.time() > deadline:
                raise GatewayError(f"timed out after {timeout}s: {sql[:120]}")
            results = res.get("results") or {}
            columns = [c["name"] for c in results.get("columns", [])] or columns
            rows += [r["fields"] for r in results.get("data", [])]
            if res.get("resultType") == "NOT_READY":
                time.sleep(0.2)
            path = res.get("nextResultUri")
    finally:
        try:
            gw("DELETE", f"/v1/sessions/{session}/operations/{op}/close")
        except (GatewayError, requests.RequestException):
            pass
    return columns, rows


def collect_rows(session, sql, limit=50, seconds=20):
    """Run a (possibly unbounded, streaming) query and return (columns, rows) gathered
    until `limit` rows arrived or `seconds` passed, then close it, which cancels its job."""
    op = gw("POST", f"/v1/sessions/{session}/statements", {"statement": sql})["operationHandle"]
    path, rows, columns, deadline = result_path(session, op), [], [], time.time() + seconds
    try:
        while path and len(rows) < limit and time.time() < deadline:
            res = gw("GET", path)
            if res.get("resultType") == "EOS":
                break
            results = res.get("results") or {}
            columns = [c["name"] for c in results.get("columns", [])] or columns
            for r in results.get("data", []):
                # Changelog rows: keep inserts and the new side of updates.
                if r.get("kind", "INSERT") in ("INSERT", "UPDATE_AFTER"):
                    rows.append(r["fields"])
            if not results.get("data"):
                time.sleep(0.5)
            path = res.get("nextResultUri")
    finally:
        try:
            gw("DELETE", f"/v1/sessions/{session}/operations/{op}/close")
        except (GatewayError, requests.RequestException):
            pass
    return columns, rows[:limit]


def execute_and_wait(session, sql, timeout=60):
    query_rows(session, sql, timeout)


def ident(*parts):
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


def flink(method, path, **kw):
    r = requests.request(method, FLINK + path, timeout=kw.pop("timeout", 30), **kw)
    if r.status_code >= 400:
        raise GatewayError(error_text(r.text))
    return r.json() if r.text else {}
