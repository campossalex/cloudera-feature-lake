#!/usr/bin/env python3
"""Build a point-in-time training set from the Iceberg tier, outside Flink.

Reads the tiered Iceberg tables betting.bets and betting.bet_settlements through
Cloudera's Iceberg REST Catalog (the Hive Metastore "REST Catalog Service") with
pyiceberg, and for every bet computes the features as they stood when it was placed
(only earlier bets count, so nothing leaks from the future):

    bets_prev_10min     bets by the same player in the 10 minutes before
    avg_stake_prev_7d   their average stake over the 7 days before
    label               the bet's settlement outcome (win / loss / void), if settled

This is the same set as the "Point-in-time training set" query in
flink_sql/07_analytics_and_monitoring.sql, computed by an external engine.

    /opt/feature-lake/venv/bin/python bin/training_set.py [--hours 24] [--out train.csv]

ICEBERG_REST_URI comes from the environment or /opt/feature-lake/feature-lake.env
(install.sh sets it only if the REST endpoint answered). Without it, the script prints
the Flink SQL batch query to run in the SQL editor instead. Optional:
ICEBERG_REST_WAREHOUSE and ICEBERG_REST_TOKEN (a bearer token, for a Knox-fronted endpoint).
"""
import argparse
import bisect
import csv
import datetime as dt
import os
import re
import sys
from collections import defaultdict

FL_HOME = os.environ.get("FL_HOME", "/opt/feature-lake")
ENV_FILE = os.path.join(FL_HOME, "feature-lake.env")
SQL_07 = os.path.join(FL_HOME, "sql", "07_analytics_and_monitoring.sql")
REPO_07 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "flink_sql",
                       "07_analytics_and_monitoring.sql")


def env(name):
    if os.environ.get(name):
        return os.environ[name]
    try:
        with open(ENV_FILE) as f:
            for line in f:
                m = re.match(rf"\s*{name}=(.*)", line)
                if m:
                    return m.group(1).strip().strip("'\"")
    except OSError:
        pass
    return ""


def print_flink_query():
    path = SQL_07 if os.path.exists(SQL_07) else REPO_07
    text = open(path).read()
    start = text.index("-- Point-in-time training set")
    end = text.index("LIMIT 100;", start) + len("LIMIT 100;")
    print("ICEBERG_REST_URI is not set: the Iceberg REST Catalog was not detected.\n"
          "Run this in the SQL editor (complete mode) instead:\n", file=sys.stderr)
    print(text[start:end])
    print("\nSET 'execution.runtime-mode' = 'streaming';")


def load(catalog, name, cols, since):
    from pyiceberg.expressions import GreaterThanOrEqual
    kw = {"selected_fields": cols}
    if since is not None:
        kw["row_filter"] = GreaterThanOrEqual("event_ts", since.isoformat())
    return catalog.load_table(name).scan(**kw).to_arrow().to_pylist()


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--hours", type=float, default=24,
                    help="bets placed in the last N hours (0 = all); history for the "
                         "7-day average is read regardless")
    ap.add_argument("--out", default="-", help="CSV file, or - for stdout (default)")
    ap.add_argument("--namespace", default="betting")
    args = ap.parse_args()

    uri = env("ICEBERG_REST_URI")
    if not uri:
        print_flink_query()
        return 2

    from pyiceberg.catalog import load_catalog
    props = {"type": "rest", "uri": uri}
    if env("ICEBERG_REST_WAREHOUSE"):
        props["warehouse"] = env("ICEBERG_REST_WAREHOUSE")
    if env("ICEBERG_REST_TOKEN"):
        props["token"] = env("ICEBERG_REST_TOKEN")
    catalog = load_catalog("cloudera", **props)

    now = dt.datetime.utcnow()
    since = None if args.hours <= 0 else now - dt.timedelta(hours=args.hours)
    history_since = None if since is None else since - dt.timedelta(days=7)

    bets = load(catalog, f"{args.namespace}.bets",
                ("bet_id", "player_id", "amount", "event_ts"), history_since)
    settled = load(catalog, f"{args.namespace}.bet_settlements",
                   ("bet_id", "outcome", "event_ts"), history_since)
    outcome = {r["bet_id"]: r["outcome"] for r in settled}
    print(f"read {len(bets)} bets, {len(settled)} settlements from {uri}", file=sys.stderr)

    per_player = defaultdict(list)
    for r in bets:
        per_player[r["player_id"]].append(r)

    out = sys.stdout if args.out == "-" else open(args.out, "w", newline="")
    w = csv.writer(out)
    w.writerow(["bet_id", "player_id", "event_ts", "amount",
                "bets_prev_10min", "avg_stake_prev_7d", "label"])
    rows = 0
    for player, rs in per_player.items():
        rs.sort(key=lambda r: r["event_ts"])
        ts = [r["event_ts"] for r in rs]
        prefix = [0.0]
        for r in rs:
            prefix.append(prefix[-1] + float(r["amount"]))
        for i, r in enumerate(rs):
            if since is not None and r["event_ts"] < since:
                continue
            lo10 = bisect.bisect_left(ts, r["event_ts"] - dt.timedelta(minutes=10), 0, i)
            lo7d = bisect.bisect_left(ts, r["event_ts"] - dt.timedelta(days=7), 0, i)
            n7d = i - lo7d
            avg7d = (prefix[i] - prefix[lo7d]) / n7d if n7d else None
            w.writerow([r["bet_id"], player, r["event_ts"].isoformat(sep=" "),
                        r["amount"], i - lo10,
                        "" if avg7d is None else round(avg7d, 2),
                        outcome.get(r["bet_id"], "")])
            rows += 1
    if out is not sys.stdout:
        out.close()
    print(f"wrote {rows} rows", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
