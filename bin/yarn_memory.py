#!/usr/bin/env python3
"""Check YARN's memory settings through the Cloudera Manager API and raise them if needed.

The feature store needs an 8 GB container (the Flink session's TaskManager) and room for
the session (JM 2 GB + TM 8 GB) plus the Fluss tiering service (~3 GB each). Cloudera
Manager's defaults are smaller, and cloudera-ce-aws does not change them.

    bin/yarn_memory.py

Settings (environment, or lines in /opt/feature-lake/feature-lake.env):
    CM_URL                  default http://$(hostname -f):7180
    CM_USER / CM_PASSWORD   default admin / 12345678 (cloudera-ce-aws common_password)
    CM_CLUSTER              default: the first cluster
    YARN_NM_MEMORY_MB       minimum NodeManager Container Memory, default 16384
    YARN_MAX_ALLOCATION_MB  minimum Container Memory Maximum, default 8192
    YARN_AUTOCONFIG         1 (default): raise the settings and restart YARN; 0: check only

Values above the target are never lowered. Exit codes:
    0   every setting is at its target or above
    10  settings raised and YARN restarted
    2   could not check or change (message on stderr)
    3   below target, but not changed (YARN_AUTOCONFIG=0, or the host has too little RAM)
"""
import base64
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

CM_URL = os.environ.get("CM_URL") or f"http://{os.environ.get('FQDN') or socket.getfqdn()}:7180"
CM_USER = os.environ.get("CM_USER") or "admin"
CM_PASSWORD = os.environ.get("CM_PASSWORD") or "12345678"
NM_TARGET = int(os.environ.get("YARN_NM_MEMORY_MB") or 16384)
MAX_TARGET = int(os.environ.get("YARN_MAX_ALLOCATION_MB") or 8192)
AUTOCONFIG = (os.environ.get("YARN_AUTOCONFIG") or "1") != "0"
RESTART_TIMEOUT = int(os.environ.get("YARN_RESTART_TIMEOUT") or 600)

# role type -> the setting that matters on its config groups
SETTINGS = {"NODEMANAGER": ("yarn_nodemanager_resource_memory_mb", NM_TARGET, "NodeManager Container Memory"),
            "RESOURCEMANAGER": ("yarn_scheduler_maximum_allocation_mb", MAX_TARGET, "Container Memory Maximum")}


class Fail(Exception):
    pass


_AUTH = "Basic " + base64.b64encode(f"{CM_USER}:{CM_PASSWORD}".encode()).decode()


def cm(method, path, body=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(CM_URL.rstrip("/") + "/api" + path, data=data, method=method,
                                 headers={"Authorization": _AUTH, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode()
    except urllib.error.HTTPError as e:
        if e.code == 401:
            raise Fail(f"Cloudera Manager refused user {CM_USER!r} (401): set CM_USER / CM_PASSWORD "
                       f"(env or /opt/feature-lake/feature-lake.env) and rerun") from None
        raise Fail(f"Cloudera Manager: {method} {path}: HTTP {e.code}") from None
    except (urllib.error.URLError, OSError) as e:
        raise Fail(f"Cloudera Manager is not answering at {CM_URL}: {getattr(e, 'reason', e)}") from None
    try:
        return json.loads(raw)
    except ValueError:
        return raw.strip().strip('"')     # /version answers with a bare string


def q(s):
    return urllib.parse.quote(s, safe="")


def host_mem_mb():
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) // 1024
    except OSError:
        pass
    return None


def main():
    v = cm("GET", "/version")
    clusters = [c["name"] for c in cm("GET", f"/{v}/clusters").get("items", [])]
    want = os.environ.get("CM_CLUSTER")
    if want and want not in clusters:
        raise Fail(f"no cluster {want!r} in Cloudera Manager (has: {', '.join(clusters) or 'none'})")
    if not clusters:
        raise Fail("Cloudera Manager has no cluster")
    cbase = f"/{v}/clusters/{q(want or clusters[0])}"
    yarn = next((s["name"] for s in cm("GET", f"{cbase}/services").get("items", []) if s.get("type") == "YARN"), None)
    if not yarn:
        raise Fail("no YARN service in the cluster")
    sbase = f"{cbase}/services/{q(yarn)}"

    low = []      # (group, setting, current, target, label)
    for g in cm("GET", f"{sbase}/roleConfigGroups").get("items", []):
        if g.get("roleType") not in SETTINGS:
            continue
        key, target, label = SETTINGS[g["roleType"]]
        items = cm("GET", f"{sbase}/roleConfigGroups/{q(g['name'])}/config?view=full").get("items", [])
        it = next((i for i in items if i.get("name") == key), None)
        if it is None:
            continue
        raw = it.get("value", it.get("default"))
        try:
            cur = int(raw)
        except (TypeError, ValueError):
            raise Fail(f"{key} on {g['name']} is not a number: {raw!r}") from None
        mark = "ok" if cur >= target else "low"
        print(f"{label} ({g['name']}): {cur} MB, target {target} MB  [{mark}]")
        if cur < target:
            low.append((g["name"], key, cur, target, label))

    if not low:
        return 0
    if not AUTOCONFIG:
        print("YARN_AUTOCONFIG=0: not changing anything; raise them in Cloudera Manager (YARN > Configuration)",
              file=sys.stderr)
        return 3
    mem = host_mem_mb()
    if mem is not None and any(k == SETTINGS["NODEMANAGER"][0] and t > mem // 2 for _, k, _, t, _ in low):
        print(f"the host has {mem} MB of RAM; {NM_TARGET} MB for YARN would leave too little for the other "
              f"roles: use a larger instance or set YARN_NM_MEMORY_MB", file=sys.stderr)
        return 3

    for group, key, cur, target, label in low:
        cm("PUT", f"{sbase}/roleConfigGroups/{q(group)}/config", {"items": [{"name": key, "value": str(target)}]})
        print(f"set {label} ({group}): {cur} -> {target} MB")
    print("restarting YARN (running YARN applications are stopped; install.sh starts its own again)")
    cmd = cm("POST", f"{sbase}/commands/restart", {})
    deadline = time.time() + RESTART_TIMEOUT
    while cmd.get("active", True):
        if time.time() > deadline:
            raise Fail(f"the YARN restart (command {cmd.get('id')}) is still running after {RESTART_TIMEOUT} s: "
                       f"check Cloudera Manager > Running Commands")
        time.sleep(5)
        cmd = cm("GET", f"/{v}/commands/{cmd['id']}")
    if not cmd.get("success"):
        raise Fail(f"the YARN restart failed: {cmd.get('resultMessage') or 'see Cloudera Manager > Commands'}")
    print("YARN restarted")
    return 10


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Fail as e:
        print(e, file=sys.stderr)
        sys.exit(2)
