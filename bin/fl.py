#!/usr/bin/env python3
"""Command line for the feature-store app (sql-editor, /api/fl/), used by install.sh and
uninstall.sh. Only the standard library, so it runs with any python3.

    fl.py import seed/betting.json [--simple]   register sources, stores and features
    fl.py deploy-all [--all]                   create the tables, deploy the ingest jobs and
                                               the features (--all: every feature, not only
                                               those whose desired state is running)
    fl.py job-names                            one Flink job name per line
    fl.py databases                            the Fluss databases the app writes to
    fl.py lake-snapshots                       "<source|store> <name> <n>" per tiered table:
                                               its Iceberg snapshot count (-1: unreadable)
    fl.py overview

APP_URL defaults to http://localhost:$EDITOR_PORT.
"""
import json
import os
import sys
import urllib.error
import urllib.request

APP = os.environ.get("APP_URL", f"http://localhost:{os.environ.get('EDITOR_PORT', '8094')}").rstrip("/")


def call(method, path, body=None, timeout=1800):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(APP + "/api/fl/" + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        try:
            msg = json.load(e).get("error")
        except ValueError:
            msg = e.reason
        sys.exit(f"ERROR: {method} /api/fl/{path}: {e.code} {msg}")
    except urllib.error.URLError as e:
        sys.exit(f"ERROR: the app at {APP} is not answering: {e.reason}")


def report_deploy(rep):
    for kind in ("stores", "ingest", "features"):
        for name, r in rep.get(kind, {}).items():
            print(f"    {kind[:-1] if kind != 'ingest' else 'ingest':<8} {name}  {json.dumps(r)}")
    for name, err in rep.get("errors", {}).items():
        print(f"    ERROR    {name}: {err}")
    return 1 if rep.get("errors") else 0


def main(argv):
    if not argv:
        sys.exit(__doc__)
    cmd, args = argv[0], argv[1:]
    if cmd == "import":
        if not args:
            sys.exit("usage: fl.py import <file.json> [--simple]")
        with open(args[0]) as f:
            data = json.load(f)
        rep = call("POST", "import", {"data": data, "simple": "--simple" in args})
        for kind in ("sources", "stores", "features"):
            print(f"    {kind:<9} {', '.join(rep.get(kind, [])) or '-'}")
        return 0
    if cmd == "deploy-all":
        rep = call("POST", "deploy-all", {"features": "all" if "--all" in args else "desired"})
        return report_deploy(rep)
    if cmd == "job-names":
        for j in call("GET", "jobs")["jobs"]:
            print(j["name"])
        return 0
    if cmd == "databases":
        for d in call("GET", "jobs")["databases"]:
            print(d)
        return 0
    if cmd == "lake-snapshots":
        tiered = [("source", x["name"]) for x in call("GET", "sources")["sources"]
                  if (x.get("materialize") or {}).get("tiering")]
        tiered += [("store", x["name"]) for x in call("GET", "stores")["stores"] if x.get("tiering")]
        for kind, name in tiered:
            try:
                req = urllib.request.Request(f"{APP}/api/fl/lake/{kind}/{name}")
                with urllib.request.urlopen(req, timeout=120) as r:
                    n = len(json.load(r).get("rows") or [])
            except (urllib.error.URLError, ValueError, OSError):
                n = -1
            print(kind, name, n)
        return 0
    if cmd == "overview":
        print(json.dumps(call("GET", "overview"), indent=2))
        return 0
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
