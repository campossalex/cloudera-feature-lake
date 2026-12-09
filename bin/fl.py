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
    fl.py features [--tag t]                   every feature: store, columns, tags, owner, state
    fl.py lookup <store> <key> [--max-staleness 30s] [--strict]
                                               one key through the Lookup API (via the app)
    fl.py alerts                               the latest job alerts
    fl.py profile <store> <feature> [--days N] the feature's columns per day, from the history
    fl.py sets                                 the feature sets
    fl.py set-lookup <set> <key> [name=value ...]
                                               a feature set for one key; name=value are
                                               request parameters for expression columns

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
    for kind in ("stores", "history", "ingest", "features"):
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
        for kind in ("sources", "stores", "features", "feature_sets"):
            print(f"    {kind:<12} {', '.join(rep.get(kind, [])) or '-'}")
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
    if cmd == "features":
        tag = args[args.index("--tag") + 1].lstrip("#").lower() if "--tag" in args else None
        for st in call("GET", "stores")["stores"]:
            for f in st["features"]:
                if tag and tag not in (f.get("tags") or []):
                    continue
                print(f"{st['name']}.{f['name']:<28} {f['status']['state']:<12} {','.join(f['outputs']):<30} "
                      f"{' '.join('#' + t for t in f.get('tags') or []):<24} {f.get('owner') or ''}")
        return 0
    if cmd == "lookup":
        if len(args) < 2:
            sys.exit("usage: fl.py lookup <store> <key> [--max-staleness 30s] [--strict]")
        import urllib.parse
        q = {}
        if "--max-staleness" in args:
            q["max_staleness"] = args[args.index("--max-staleness") + 1]
        if "--strict" in args:
            q["strict"] = "1"
        path = f"lookup/{urllib.parse.quote(args[0])}/{urllib.parse.quote(args[1], safe='')}"
        req = urllib.request.Request(APP + "/api/fl/" + path + ("?" + urllib.parse.urlencode(q) if q else ""))
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                out = json.load(r)
        except urllib.error.HTTPError as e:
            out = json.load(e)
        print(json.dumps(out, indent=2))
        return 0 if out.get("found") else 1
    if cmd == "alerts":
        r = call("GET", "alerts")
        for a in r["alerts"]:
            print(f"{a['at']}  {a['level']:<5}  {a['message']}")
        if not r["webhook"]:
            print("(ALERT_WEBHOOK_URL is not set: alerts are only kept here)")
        return 0
    if cmd == "profile":
        if len(args) < 2:
            sys.exit("usage: fl.py profile <store> <feature> [--days N]")
        days = f"?days={args[args.index('--days') + 1]}" if "--days" in args else ""
        p = call("GET", f"stores/{args[0]}/features/{args[1]}/profile{days}")
        cols = [c["name"] for c in p["columns"]]
        print(f"{p['store']}.{p['feature']}: {p['days']} days since {p['since']}")
        for r in p["rows"]:
            parts = []
            for c in cols:
                n = r.get(f"{c}__n") or 0
                nulls = 100 * (1 - n / r["rows"]) if r["rows"] else 0
                mean = r.get(f"{c}__mean")
                parts.append(f"{c}: null {nulls:.0f}%" + (f" min {r[c + '__min']:g} mean {mean:.3g} max {r[c + '__max']:g}"
                                                         if mean is not None else ""))
            print(f"  {r['day']}  rows={r['rows']:<8} " + "  ".join(parts))
        return 0
    if cmd == "sets":
        for fs in call("GET", "sets")["sets"]:
            print(f"{fs['name']:<24} v{fs['version']:<4} {', '.join(fs['features'])}")
        return 0
    if cmd == "set-lookup":
        if len(args) < 2:
            sys.exit("usage: fl.py set-lookup <set> <key> [name=value ...]")
        import urllib.parse
        q = dict(a.split("=", 1) for a in args[2:] if "=" in a)
        path = f"set-lookup/{urllib.parse.quote(args[0])}/{urllib.parse.quote(args[1], safe='')}"
        req = urllib.request.Request(APP + "/api/fl/" + path + ("?" + urllib.parse.urlencode(q) if q else ""))
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                out = json.load(r)
        except urllib.error.HTTPError as e:
            out = json.load(e)
        print(json.dumps(out, indent=2))
        return 0 if any((out.get("found") or {}).values()) else 1
    if cmd == "overview":
        print(json.dumps(call("GET", "overview"), indent=2))
        return 0
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
