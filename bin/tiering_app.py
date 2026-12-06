#!/usr/bin/env python3
"""Print the YARN application id of the running Fluss tiering service, or exit 1.

The YARN application name is not reliable: cloudera-ce-aws asks for
`fluss-tiering-service`, but CSA's `flink run -t yarn-per-job` names it
"Flink per-job cluster". So a live Flink application counts as the tiering service when
its name says so, or when its JobManager runs a job named "Fluss Lake Tiering Service ...".

    bin/tiering_app.py [RM_URL]     (default http://$(hostname -f):8088)

Prints "<app id> avro-broken" instead when the app's job has failed on the Avro clash
(NoSuchMethodError LogicalTypes.timestampNanos): a tiering service submitted without
Avro 1.12 shipped, which never commits anything to Iceberg.
"""
import json
import socket
import sys
import urllib.request

NAME = "fluss-tiering-service"
JOB_PREFIX = "Fluss Lake Tiering Service"


def get(url, timeout=10):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def avro_broken(rm, app):
    try:
        for job in get(f"{rm}/proxy/{app['id']}/jobs/overview", timeout=5).get("jobs", []):
            exc = get(f"{rm}/proxy/{app['id']}/jobs/{job['jid']}/exceptions", timeout=5)
            if "timestampNanos" in json.dumps(exc):
                return True
    except Exception:
        pass
    return False


def find(rm):
    apps = (get(f"{rm}/ws/v1/cluster/apps?states=NEW,SUBMITTED,ACCEPTED,RUNNING").get("apps") or {}).get("app") or []
    for a in sorted(apps, key=lambda a: -a.get("startedTime", 0)):
        if a.get("name") == NAME:
            return a
        if a.get("applicationType") != "Apache Flink" or a.get("state") != "RUNNING":
            continue
        try:
            jobs = get(f"{rm}/proxy/{a['id']}/jobs/overview", timeout=5).get("jobs", [])
        except Exception:
            continue
        if any(j.get("name", "").startswith(JOB_PREFIX) and j.get("state") not in ("FAILED", "CANCELED", "FINISHED") for j in jobs):
            return a
    return None


if __name__ == "__main__":
    rm = (sys.argv[1] if len(sys.argv) > 1 else f"http://{socket.getfqdn()}:8088").rstrip("/")
    app = find(rm)
    if not app:
        sys.exit(1)
    print(app["id"] + (" avro-broken" if avro_broken(rm, app) else ""))
