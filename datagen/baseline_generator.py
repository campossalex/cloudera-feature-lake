# Purpose: Generates realistic background betting traffic for the betting_features demo.
#
# Seeds num_players synthetic players + wallets into PostgreSQL progressively (a background
# thread, seed_players_per_second; a restart resumes) so the postgres-cdc → Fluss pipeline
# captures them gradually. Events only go to the players loaded so far.
# Players are a function of their index (id, country, profile), so millions cost no memory.
#
# Then runs an infinite loop producing to three Kafka topics (CDP Kafka):
#   bets             — bet placements (single / accumulator / live)
#   bet_settlements  — win / loss outcomes (30–120 s after placement)
#   login_events     — session starts (1–2 per day per player)
#
# Event times are naive wall-clock strings: run it with TZ=UTC (bin/services.sh does).
#
# All behaviour is within normal thresholds so the feature store is populated
# with "safe" values before the outliner generator fires during the demo.

import configparser
import heapq
import os
import json
import random
import threading
import time
import uuid
from datetime import datetime, date

import psycopg2
from psycopg2.extras import execute_values
from faker import Faker
from kafka import KafkaProducer

from avro_kafka import AvroValues, money, now_millis
from live_rates import Bucket, LiveRates, Meter, serve

fake = Faker()
random.seed(42)

# ── Configuration ──────────────────────────────────────────────────────────────
config = configparser.ConfigParser()
config.read("configuration/configuration.ini")

BOOTSTRAP     = config["KAFKA"]["bootstrap_servers"]
T_BETS        = config["KAFKA"]["topic_bets"]
T_SETTLEMENTS = config["KAFKA"]["topic_settlements"]
T_LOGINS      = config["KAFKA"]["topic_logins"]
SCHEMA_REGISTRY = config["KAFKA"]["schema_registry_url"]

PG_HOST = config["POSTGRES"]["host"]
PG_PORT = int(config["POSTGRES"]["port"])
PG_DB   = config["POSTGRES"]["database"]
PG_USER = config["POSTGRES"]["user"]
PG_PASS = config["POSTGRES"]["password"]

NUM_PLAYERS     = int(config["GENERATOR"]["num_players"])
MIN_FREQ_MS     = int(config["GENERATOR"]["min_event_freq_ms"])
MAX_FREQ_MS     = int(config["GENERATOR"]["max_event_freq_ms"])
NUM_PLAYERS     = int(os.environ.get("NUM_PLAYERS") or NUM_PLAYERS)

# Event rates per topic, changed live from the Load generator UI (live_rates.py, on
# LOADGEN_PORT, 9054). None = the demo pace: a bet every 300-600 ms, a login
# every 50 bets, each bet settled 30-120 s later. Settlements settle real bets (a share of
# them), so their rate can't exceed the bets'. Starting values: [GENERATOR] or the
# environment (BETS_PER_SECOND, SETTLEMENTS_PER_SECOND, LOGINS_PER_SECOND).
def _rate(name, default="0"):
    return float(os.environ.get(name.upper()) or config["GENERATOR"].get(name, default))
INITIAL_RATES = {"bets": _rate("bets_per_second"), "settlements": _rate("settlements_per_second"),
                 "logins": _rate("logins_per_second")}
CONTROL_PORT = int(os.environ.get("LOADGEN_PORT") or 9054)        # the Load generator UI and its API
APP_URL = os.environ.get("FEATURELAKE_APP_URL", "http://127.0.0.1:8094").rstrip("/")
MAX_PER_TOPIC = float(os.environ.get("LOADGEN_MAX_PER_SECOND") or 10000)
MAX_TOTAL = float(os.environ.get("LOADGEN_MAX_TOTAL") or 20000)
DEMO_BETS_PER_SECOND = 2000 / (MIN_FREQ_MS + MAX_FREQ_MS)
MAX_PENDING = 2_000_000          # bets awaiting settlement kept in memory, at most
# New players are added to PostgreSQL progressively, this many per second (in batches every
# few seconds), so neither PostgreSQL nor the CDC job takes them all at once; events only
# go to players already added.
SEED_PLAYERS_PER_SECOND = _rate("seed_players_per_second", "1000")

# ── Constants ──────────────────────────────────────────────────────────────────
SPORTS    = ["football", "basketball", "tennis", "horse_racing", "cricket",
             "golf", "rugby", "baseball"]
BET_TYPES = ["single", "accumulator", "live"]
KYC_TIERS = ["BASIC", "STANDARD", "ENHANCED"]
COUNTRIES = ["GB", "DE", "FR", "ES", "IT", "NL", "SE", "NO", "AU", "CA"]
DEVICES   = ["mobile", "desktop", "tablet"]

# ── Helpers ────────────────────────────────────────────────────────────────────
def to_json(v):
    return json.dumps(v, default=str).encode("utf-8")


def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

def rand_odds():
    """Normal bettors favor 2.0–4.0; longshots exist but are rare."""
    return round(random.choices(
        [random.uniform(2.0, 3.5), random.uniform(3.5, 7.0), random.uniform(7.0, 15.0)],
        weights=[0.55, 0.30, 0.15]
    )[0], 2)

def rand_stake():
    """Casual bettors: mostly small stakes."""
    return round(random.choices(
        [random.uniform(5, 25), random.uniform(25, 80)],
        weights=[0.90, 0.10]
    )[0], 2)


# ── Player pool ────────────────────────────────────────────────────────────────
# Player i is a pure function of i: its id, country and profile come from a hash of the
# index, so millions of players need no memory, and every restart produces the same ids
# (the ones already seeded into PostgreSQL and the feature store).
def _mix(i):
    """A bijection on 32-bit ints: distinct i give distinct ids."""
    x = (i * 2654435761 + 0x9E3779B9) & 0xFFFFFFFF
    x ^= x >> 16; x = (x * 0x45D9F3B) & 0xFFFFFFFF; x ^= x >> 16
    return x

def player(i):
    if i == NUM_PLAYERS:
        return TEST_PLAYER
    h = _mix(i)
    return {"player_id": f"P-{h:08X}", "country": COUNTRIES[h % len(COUNTRIES)], "_h": h}

LOADED = 0   # players 0..LOADED-1 are in PostgreSQL; seed_loop() raises it

def random_player():
    """Uniform over the players loaded so far plus P-TEST."""
    i = random.randrange(LOADED + 1)
    return TEST_PLAYER if i == LOADED else player(i)

def profile_row(i):
    """players and player_wallets columns of player i, derived from its hash."""
    p = player(i); h = p["_h"]
    kyc = KYC_TIERS[0 if h % 100 < 50 else 1 if h % 100 < 85 else 2]
    reg = date.fromordinal(date.today().toordinal() - (h >> 4) % 1825)
    balance = 10 + (h >> 8) % 199000 / 100
    deposits = 100 + (h >> 12) % 990000 / 100
    return (p["player_id"], f"user_{h:08x}", kyc, reg.isoformat(), p["country"],
            f"{balance:.2f}", f"{deposits:.2f}")


def _connect():
    return psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS)

def _exists(cur, i):
    cur.execute("SELECT 1 FROM public.player_wallets WHERE player_id = %s", (player(i)["player_id"],))
    return cur.fetchone() is not None

def loaded_count(cur):
    """How many players are already in PostgreSQL. They are added in index order, so this is a
    binary search for the first index whose wallet is missing (about 22 lookups for 3 million)."""
    if not _exists(cur, 0):
        return 0
    lo, hi = 0, NUM_PLAYERS          # player lo is there; hi is the first unknown bound
    if _exists(cur, NUM_PLAYERS - 1):
        return NUM_PLAYERS
    hi = NUM_PLAYERS - 1             # not there
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if _exists(cur, mid):
            lo = mid
        else:
            hi = mid
    return hi

def insert_players(cur, rows):
    """rows: profile tuples. Players first (player_wallets references them)."""
    execute_values(cur, """INSERT INTO public.players (player_id, username, kyc_tier, registration_date, country)
                           VALUES %s ON CONFLICT (player_id) DO NOTHING""", [r[:5] for r in rows])
    execute_values(cur, """INSERT INTO public.player_wallets (player_id, balance, lifetime_deposits, lifetime_withdrawals)
                           VALUES %s ON CONFLICT (player_id) DO NOTHING""", [(r[0], r[5], r[6], 0) for r in rows])

def seed_start():
    """P-TEST and, on a first run, the first batch, so events have players from the start.
    Returns the number of players loaded."""
    global LOADED
    conn = _connect()
    try:
        with conn, conn.cursor() as cur:
            t = TEST_PLAYER
            insert_players(cur, [(t["player_id"], t["username"], t["kyc_tier"], t["registration_date"],
                                  t["country"], t["balance"], t["lifetime_deposits"])])
            LOADED = loaded_count(cur)
            if LOADED == 0:
                first = min(NUM_PLAYERS, max(1, int(SEED_PLAYERS_PER_SECOND * 5)))
                insert_players(cur, [profile_row(i) for i in range(first)])
                LOADED = first
    finally:
        conn.close()
    print(f"{LOADED} of {NUM_PLAYERS} players in PostgreSQL", flush=True)

def seed_loop():
    """Background thread: add the remaining players, SEED_PLAYERS_PER_SECOND on average, one
    committed batch every 5 s (or 1000 rows, whichever is larger)."""
    global LOADED
    batch = max(1000, int(SEED_PLAYERS_PER_SECOND * 5))
    pause = batch / SEED_PLAYERS_PER_SECOND
    conn = _connect()
    t0, start = time.time(), LOADED
    try:
        while LOADED < NUM_PLAYERS:
            t = time.time()
            end = min(NUM_PLAYERS, LOADED + batch)
            with conn, conn.cursor() as cur:
                insert_players(cur, [profile_row(i) for i in range(LOADED, end)])
            LOADED = end
            if LOADED % (batch * 12) < batch or LOADED == NUM_PLAYERS:
                rate = (LOADED - start) / max(1e-9, time.time() - t0)
                left = (NUM_PLAYERS - LOADED) / rate if rate else 0
                print(f"[SEED] {LOADED} of {NUM_PLAYERS} players ({rate:.0f}/s, {left / 60:.0f} min left)", flush=True)
            time.sleep(max(0.0, pause - (time.time() - t)))
    except Exception as e:   # the events keep going over the players loaded so far
        print(f"[SEED] stopped at {LOADED} players: {e}", flush=True)
    finally:
        conn.close()


# ── Event factories ────────────────────────────────────────────────────────────
def make_bet(player):
    stake = rand_stake()
    bet_id = "BET-" + uuid.uuid4().hex[:10].upper()
    return {
        "bet_id":     bet_id,
        "player_id":  player["player_id"],
        "amount":     stake,
        "bet_type":   random.choices(BET_TYPES, weights=[0.70, 0.20, 0.10])[0],
        "sport":      random.choice(SPORTS),
        "odds":       rand_odds(),
        "event_time": now_str(),
    }, bet_id, stake


def make_settlement(player_id, bet_id, stake):
    outcome = random.choices(["win", "loss", "void"], weights=[0.45, 0.50, 0.05])[0]
    payout  = round(stake * random.uniform(1.5, 4.0), 2) if outcome == "win" else 0.00
    return {
        "settlement_id": "SET-" + uuid.uuid4().hex[:10].upper(),
        "bet_id":        bet_id,
        "player_id":     player_id,
        "outcome":       outcome,
        "stake":         money(stake),
        "payout_amount": money(payout),
        "event_ts":      now_millis(),     # Avro timestamp-millis (bet_settlement.avsc)
    }


def make_login(player):
    return {
        "event_id":    "LOG-" + uuid.uuid4().hex[:10].upper(),
        "player_id":   player["player_id"],
        "session_id":  "SES-" + uuid.uuid4().hex[:8].upper(),
        "device_type": random.choice(DEVICES),
        "ip_address":  fake.ipv4_public(),
        "country":     player["country"],   # baseline: always home country
        "event_time":  now_str(),
    }


# ── Test player (fixed ID, random profile) ────────────────────────────────────
# Seeded into PostgreSQL so Job A (CDC → Fluss) creates a feature-store row.
# Use for ad-hoc queries:
#   SELECT * FROM fluss.betting.player_feature_store WHERE player_id = 'P-TEST'
TEST_PLAYER = {
    "player_id":         "P-TEST",
    "username":          fake.user_name(),
    "kyc_tier":          random.choices(KYC_TIERS, weights=[0.5, 0.35, 0.15])[0],
    "registration_date": fake.date_between(start_date="-3y", end_date="today"),
    "country":           random.choice(COUNTRIES),
    "balance":           round(random.uniform(100, 5000), 2),
    "lifetime_deposits": round(random.uniform(500, 20000), 2),
}


# ── Main loop ──────────────────────────────────────────────────────────────────
# The main process seeds players, serves the control API and measures; WORKERS producer
# processes send the events. A raised rate is split evenly between them (one Python process
# tops out near 3,000 events/s); at the demo pace only worker 0 sends, printing each event.
WORKERS = max(1, int(os.environ.get("LOADGEN_WORKERS") or min(4, os.cpu_count() or 1)))
KEYS = ("bets", "settlements", "logins")


def worker(idx, targets, counts, pending_n, loaded):
    """One producer process. targets: shared rates per KEYS (-1 = demo pace); counts and
    pending_n: this worker's events sent per key and bets awaiting settlement."""
    global LOADED
    random.seed(os.getpid() ^ int(time.time() * 1000))
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=str.encode,          # keyed by player_id: a player's events stay in one partition, in order
        linger_ms=5,
        batch_size=512 * 1024,
        buffer_memory=128 * 1024 * 1024,
    )
    # Bets waiting for settlement: a heap of (settle_after, player_id, bet_id, stake),
    # so the earliest is always first whatever the random delays.
    settlement_avro = AvroValues(SCHEMA_REGISTRY, T_SETTLEMENTS, "bet_settlement.avsc")
    if idx == 0:
        print(f"  bet_settlements: Avro, subject {settlement_avro.subject} (schema id {settlement_avro.schema_id})", flush=True)
    pending = []
    buckets = {k: Bucket() for k in ("bets", "logins")}
    login_credit = 0.0
    last = next_demo_bet = time.time()
    base = idx * len(KEYS)

    while True:
        now_ts = time.time()
        dt, last = now_ts - last, now_ts
        LOADED = loaded.value
        t = {k: (None if targets[i] < 0 else targets[i] / WORKERS) for i, k in enumerate(KEYS)}
        demo = {k: v is None for k, v in t.items()}
        verbose = idx == 0 and all(demo.values())       # demo pace: a line per event

        # Bets: the demo's random pause (worker 0 only), or this worker's share of the rate
        if demo["bets"]:
            n_bets = 0
            if idx == 0 and now_ts >= next_demo_bet:
                n_bets = 1
                next_demo_bet = now_ts + random.randint(MIN_FREQ_MS, MAX_FREQ_MS) / 1000
        else:
            n_bets = buckets["bets"].take(dt, t["bets"])
        bet_rate = t["bets"] or DEMO_BETS_PER_SECOND
        settle_share = 1.0 if demo["settlements"] else min(1.0, t["settlements"] / bet_rate)
        players = []
        for _ in range(n_bets):
            player = random_player()
            players.append(player)
            bet, bet_id, stake = make_bet(player)
            producer.send(T_BETS, key=player["player_id"], value=to_json(bet))
            if verbose:
                print(f"[BET] {bet_id} player={player['player_id']} "
                      f"type={bet['bet_type']} sport={bet['sport']} "
                      f"stake={stake} odds={bet['odds']}", flush=True)
            # Its settlement 30–120 s later (with a settlement rate, only that share of the bets)
            if (settle_share >= 1 or random.random() < settle_share) and len(pending) < MAX_PENDING // WORKERS:
                heapq.heappush(pending, (now_ts + random.uniform(30, 120), player["player_id"], bet_id, stake))

        # Settle pending bets whose delay has elapsed
        n_set = 0
        while pending and pending[0][0] <= now_ts:
            _, pid, bid, stake = heapq.heappop(pending)
            settlement = make_settlement(pid, bid, stake)
            producer.send(T_SETTLEMENTS, key=pid, value=settlement_avro(settlement))
            n_set += 1
            if verbose:
                print(f"[SET] {bid} → {settlement['outcome']} payout={settlement['payout_amount']}", flush=True)

        # Logins: one every 50 of this worker's bets (demo), or its share of the rate
        if demo["logins"]:
            login_credit += n_bets / 50
            n_log = int(login_credit)
            login_credit -= n_log
        else:
            n_log = buckets["logins"].take(dt, t["logins"])
        for i in range(n_log):
            who = players[i] if verbose and i < len(players) else random_player()
            producer.send(T_LOGINS, key=who["player_id"], value=to_json(make_login(who)))
            if verbose:
                print(f"[LOG] player={who['player_id']} country={who['country']}", flush=True)

        counts[base] += n_bets
        counts[base + 1] += n_set
        counts[base + 2] += n_log
        pending_n[idx] = len(pending)

        # Sleep until the next event is due (at most 50 ms, so rate changes and
        # settlements are picked up promptly).
        waits = [0.05]
        if not demo["bets"]:
            waits.append(buckets["bets"].wait(t["bets"]))
        elif idx == 0:
            waits.append(max(0.0, next_demo_bet - time.time()))
        if not demo["logins"]:
            waits.append(buckets["logins"].wait(t["logins"]))
        if pending:
            waits.append(max(0.0, pending[0][0] - time.time()))
        pause = min(waits)
        if pause > 0.0005:
            time.sleep(pause)


_feeds = {"at": 0.0, "by_topic": {}}


def _refresh_feeds():
    try:
        import urllib.request
        with urllib.request.urlopen(f"{APP_URL}/api/fl/sources", timeout=20) as r:
            srcs = json.load(r).get("sources", [])
        _feeds["by_topic"] = {(s.get("connection") or {}).get("topic"): {
            "source": s["name"], "format": s.get("format"), "used_by": s.get("used_by", [])}
            for s in srcs if s.get("kind") == "kafka"}
    except Exception:
        pass


def feeds():
    """Per generator key: the FeatureLake Kafka source on its topic and the features it feeds,
    from the app's API, refreshed in the background every 60 s (empty until the app answers)."""
    if time.time() - _feeds["at"] > 60:
        _feeds["at"] = time.time()
        threading.Thread(target=_refresh_feeds, name="feeds", daemon=True).start()
    topics = {"bets": T_BETS, "settlements": T_SETTLEMENTS, "logins": T_LOGINS}
    return {k: _feeds["by_topic"].get(t, {}) for k, t in topics.items()}


def main():
    import multiprocessing as mp
    seed_start()

    ctx = mp.get_context("fork")
    targets = ctx.Array("d", [-1.0] * len(KEYS), lock=False)
    counts = ctx.Array("q", [0] * (len(KEYS) * WORKERS), lock=False)   # per worker and key; each writes its own
    pending_n = ctx.Array("q", [0] * WORKERS, lock=False)
    loaded = ctx.Value("q", LOADED, lock=False)

    rates = LiveRates(INITIAL_RATES, MAX_PER_TOPIC, MAX_TOTAL)
    meter = Meter()

    def publish():
        for i, k in enumerate(KEYS):
            v = rates.current()[k]
            targets[i] = -1.0 if v is None else v
    publish()
    procs = [ctx.Process(target=worker, args=(i, targets, counts, pending_n, loaded), name=f"producer-{i}", daemon=True)
             for i in range(WORKERS)]
    for p in procs:
        p.start()
    # Threads only after the fork, so the producers don't inherit a thread's held locks.
    if LOADED < NUM_PLAYERS:
        print(f"  adding the other {NUM_PLAYERS - LOADED} at {SEED_PLAYERS_PER_SECOND:g}/s in the background", flush=True)
        threading.Thread(target=seed_loop, name="seed", daemon=True).start()

    serve(CONTROL_PORT, rates, meter, lambda: {
        "topics": {"bets": T_BETS, "settlements": T_SETTLEMENTS, "logins": T_LOGINS},
        "demo": {"bets": round(DEMO_BETS_PER_SECOND, 2), "settlements": round(DEMO_BETS_PER_SECOND, 2),
                 "logins": round(DEMO_BETS_PER_SECOND / 50, 3)},
        "players": LOADED, "pending_settlements": sum(pending_n), "workers": WORKERS, "sources": feeds()})

    print(f"baseline_generator started: {NUM_PLAYERS} players (+ {TEST_PLAYER['player_id']}), {LOADED} loaded")
    print(f"  Kafka: {BOOTSTRAP}; rates: {rates.current()} (None = demo pace), {WORKERS} producer processes, "
          f"Load generator UI on :{CONTROL_PORT}", flush=True)

    # Every 0.25 s: pass the targets on (and an expired reset), and count what was sent.
    prev = [0] * len(KEYS)
    report_ts, report = time.time(), [0] * len(KEYS)
    while True:
        time.sleep(0.25)
        now_ts = time.time()
        publish()
        loaded.value = LOADED
        if not all(p.is_alive() for p in procs):
            raise SystemExit("a producer process died: see the lines above")
        tot = [sum(counts[w * len(KEYS) + i] for w in range(WORKERS)) for i in range(len(KEYS))]
        for i, k in enumerate(KEYS):
            meter.add(k, tot[i] - prev[i], now_ts)
            report[i] += tot[i] - prev[i]
        prev = tot
        if now_ts - report_ts >= 10:
            if any(v is not None for v in rates.current().values()):
                dt = now_ts - report_ts
                print("[RATE] " + ", ".join(f"{report[i] / dt:.0f} {k}/s" for i, k in enumerate(KEYS))
                      + f", {sum(pending_n)} bets awaiting settlement, {LOADED} players", flush=True)
            report_ts, report = now_ts, [0] * len(KEYS)


if __name__ == "__main__":
    main()
