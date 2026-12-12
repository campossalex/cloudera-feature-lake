# Purpose: a mock HubSpot CRM for the demo, so the HTTP API source (crm_contacts) syncs
# without a HubSpot account. Served by the outlier generator (:9050).
#
#   POST /crm/v3/objects/contacts/search    HubSpot's CRM search: filterGroups on
#        lastmodifieddate (GT, epoch ms), sorts ascending, limit (max 100), after (cursor);
#        answers {"total", "results": [...], "paging": {"next": {"after": "100"}}}.
#        Like HubSpot, a query reads at most 10,000 results (after + limit > 10000 is a 400).
#
# One contact per player in PostgreSQL (refreshed every 5 minutes, so new players get a
# contact), with a VIP tier, a lifecycle stage and a self-exclusion flag derived from the
# player id. Every minute a few contacts change (tier, stage, now and then a self-exclusion
# request), which the next sync picks up through lastmodifieddate.

import hashlib
import random
import threading
import time
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request

bp = Blueprint("mock_crm", __name__)

TIERS = ["BRONZE", "SILVER", "GOLD", "PLATINUM"]
STAGES = ["lead", "customer", "customer", "customer", "evangelist"]
MAX_RESULTS = 10_000

_lock = threading.Lock()
_contacts = {}           # player_id -> contact
_load_players = None     # () -> [player_id]


def _iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def _contact(pid, now_ms):
    h = int(hashlib.sha1(pid.encode()).hexdigest()[:8], 16)
    tier = TIERS[min(3, (h % 100) // 30)]            # mostly bronze/silver/gold, a few platinum
    if pid.startswith(("BOT_", "GEO_", "STREAK_", "SPIKE_")):
        tier = "BRONZE"
    return {"id": str(100000 + h % 900000), "createdAt": _iso(now_ms - 86_400_000), "archived": False,
            "properties": {"player_id": pid, "vip_tier": tier, "lifecyclestage": STAGES[h % len(STAGES)],
                           "self_exclusion_requested": "false", "lastmodifieddate": _iso(now_ms)},
            "updatedAt": _iso(now_ms), "_ms": now_ms}


def _refresh_players():
    now = int(time.time() * 1000)
    try:
        players = _load_players() if _load_players else []
    except Exception as e:      # PostgreSQL not up yet: keep what we have
        print(f"mock CRM: could not list players: {e}", flush=True)
        return
    with _lock:
        for pid in players:
            if pid not in _contacts:
                _contacts[pid] = _contact(pid, now)


def _touch(c, now_ms):
    c["_ms"] = now_ms
    c["updatedAt"] = c["properties"]["lastmodifieddate"] = _iso(now_ms)


def _churn():
    """A few contacts change every minute: what an account manager does in the CRM."""
    with _lock:
        if not _contacts:
            return
        now = int(time.time() * 1000)
        for c in random.sample(list(_contacts.values()), min(5, len(_contacts))):
            p = c["properties"]
            r = random.random()
            if r < 0.5:
                p["vip_tier"] = TIERS[min(3, max(0, TIERS.index(p["vip_tier"]) + random.choice([-1, 1])))]
            elif r < 0.9:
                p["lifecyclestage"] = random.choice(STAGES)
            else:
                p["self_exclusion_requested"] = "true"
            _touch(c, now)
            now += 1


def start(load_players):
    """Load the players' contacts and keep them changing. load_players() -> [player_id]."""
    global _load_players
    _load_players = load_players

    def loop():
        last_refresh = 0
        while True:
            if time.time() - last_refresh > 300:
                _refresh_players()
                last_refresh = time.time()
            time.sleep(60)
            _churn()

    _refresh_players()
    threading.Thread(target=loop, daemon=True, name="mock-crm").start()


@bp.post("/crm/v3/objects/contacts/search")
def search():
    b = request.get_json(silent=True) or {}
    since = None
    for g in b.get("filterGroups") or []:
        for f in g.get("filters") or []:
            if f.get("propertyName") == "lastmodifieddate" and f.get("operator") in ("GT", "GTE"):
                try:
                    since = int(str(f.get("value")).strip())
                except ValueError:
                    return jsonify({"status": "error", "message": f"lastmodifieddate value must be epoch ms, got {f.get('value')!r}"}), 400
    limit = max(1, min(100, int(b.get("limit") or 10)))
    after = int(str(b.get("after") or "0"))
    if after + limit > MAX_RESULTS:
        return jsonify({"status": "error", "category": "VALIDATION_ERROR",
                        "message": "the search API returns at most 10,000 results per query"}), 400
    with _lock:
        rows = sorted((c for c in _contacts.values() if since is None or c["_ms"] > since),
                      key=lambda c: (c["_ms"], c["id"]))
        page = rows[after:after + limit]
        props = b.get("properties")
        results = []
        for c in page:
            p = c["properties"] if not props else {k: v for k, v in c["properties"].items() if k in props or k == "lastmodifieddate"}
            results.append({"id": c["id"], "properties": dict(p), "createdAt": c["createdAt"],
                            "updatedAt": c["updatedAt"], "archived": False})
    out = {"total": len(rows), "results": results}
    if after + limit < len(rows):
        out["paging"] = {"next": {"after": str(after + limit)}}
    return jsonify(out)


@bp.get("/crm/v3/objects/contacts/_stats")
def stats():
    """Not HubSpot: how many contacts the mock holds, for checking a sync."""
    with _lock:
        return jsonify({"contacts": len(_contacts), "latest_change": max((c["updatedAt"] for c in _contacts.values()), default=None)})
