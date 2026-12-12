# Live event rates for baseline_generator.py, and the Load generator UI that changes them:
# how many events per second the generator sends to each Kafka topic, without a restart.
#
#   GET /        the Load generator UI (load_ui.html)
#   GET /rates   targets, the rates actually sent (last 5 s), limits, the reset time
#   PUT /rates   {"rates": {"bets": 500, "logins": null}, "reset_after_min": 10}
#                a number sets that topic's rate; null or 0 returns it to the demo pace;
#                "reset": true returns every topic to the demo pace.
#
# Served on LOADGEN_PORT (9054), like the outlier generator's UI on 9050.

import json
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

KEYS = ("bets", "settlements", "logins")


class LiveRates:
    """Target events/s per key (None = the demo pace), shared by the HTTP thread and the loop."""

    def __init__(self, initial=None, max_per_key=10000.0, max_total=20000.0):
        self.max_per_key, self.max_total = float(max_per_key), float(max_total)
        self._lock = threading.Lock()
        self._targets = dict.fromkeys(KEYS)
        self.reset_at = None                      # epoch seconds, or None
        if initial:
            self.set(initial)

    def current(self):
        """The targets now; an expired reset_after returns them all to the demo pace."""
        with self._lock:
            if self.reset_at is not None and time.time() >= self.reset_at:
                self._targets, self.reset_at = dict.fromkeys(KEYS), None
            return dict(self._targets)

    def set(self, rates, reset_after_s=None, reset=False):
        """Validate and apply. Raises ValueError with a message for the caller."""
        with self._lock:
            new = dict.fromkeys(KEYS) if reset else dict(self._targets)
            for k, v in (rates or {}).items():
                if k not in KEYS:
                    raise ValueError(f"unknown topic key {k!r}: one of {', '.join(KEYS)}")
                if v is None or v == "" or v == 0:
                    new[k] = None
                    continue
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    raise ValueError(f"{k}: not a number: {v!r}")
                if v < 0:
                    raise ValueError(f"{k}: must be 0 or more")
                if v > self.max_per_key:
                    raise ValueError(f"{k}: {v:g}/s is over the limit of {self.max_per_key:g}/s per topic")
                new[k] = v
            total = sum(v for v in new.values() if v)
            if total > self.max_total:
                raise ValueError(f"{total:g} events/s in total is over the limit of {self.max_total:g}/s")
            self._targets = new
            if all(v is None for v in new.values()):
                self.reset_at = None
            elif reset_after_s:
                self.reset_at = time.time() + float(reset_after_s)
            elif reset_after_s is not None:              # 0: no automatic reset
                self.reset_at = None
            return dict(new)


class Bucket:
    """Token bucket: whole events due since the last call at `rate`/s, without bursts over 1 s."""

    def __init__(self):
        self.credit = 0.0

    def take(self, dt, rate):
        self.credit = min(self.credit + dt * rate, max(rate, 1.0))
        n = int(self.credit)
        self.credit -= n
        return n

    def wait(self, rate):
        """Seconds until the next event is due."""
        return max(0.0, (1.0 - self.credit) / rate) if rate else 1.0


class Meter:
    """Events sent per key over the last `window` seconds."""

    def __init__(self, window=5.0):
        self.window = window
        self._lock = threading.Lock()
        self._events = {k: deque() for k in KEYS}     # (second, count)

    def add(self, key, n, now=None):
        if not n:
            return
        sec = int(now if now is not None else time.time())
        with self._lock:
            q = self._events[key]
            if q and q[-1][0] == sec:
                q[-1] = (sec, q[-1][1] + n)
            else:
                q.append((sec, n))

    def rates(self, now=None):
        now = now if now is not None else time.time()
        out = {}
        with self._lock:
            for k, q in self._events.items():
                while q and q[0][0] < now - self.window - 1:
                    q.popleft()
                # whole seconds already over, so a second still filling doesn't read low
                full = [c for s, c in q if now - self.window - 1 <= s < int(now)]
                out[k] = round(sum(full) / self.window, 1)
        return out


UI = os.path.join(os.path.dirname(os.path.abspath(__file__)), "load_ui.html")


def serve(port, rates, meter, info, host="0.0.0.0"):
    """Run the UI and control API in a daemon thread. `info()` adds topics, players, demo rates."""

    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _state(self):
            return {"targets": rates.current(), "actual": meter.rates(),
                    "max_per_topic": rates.max_per_key, "max_total": rates.max_total,
                    "reset_at": rates.reset_at, **info()}

        def do_GET(self):
            path = self.path.split("?")[0].rstrip("/")
            if path == "/rates":
                return self._send(200, self._state())
            if path in ("", "/index.html"):
                with open(UI, "rb") as f:
                    data = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                return self.wfile.write(data)
            self._send(404, {"error": "not found"})

        def do_PUT(self):
            if self.path.rstrip("/") != "/rates":
                return self._send(404, {"error": "not found"})
            try:
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
                mins = body.get("reset_after_min")
                rates.set(body.get("rates"), None if mins is None else float(mins) * 60, bool(body.get("reset")))
            except ValueError as e:
                return self._send(400, {"error": str(e)})
            print(f"[RATES] set to {rates.current()}"
                  + (f", back to the demo pace at {time.strftime('%H:%M:%S', time.localtime(rates.reset_at))}"
                     if rates.reset_at else ""), flush=True)
            self._send(200, self._state())

        do_POST = do_PUT

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer((host, port), Handler)
    threading.Thread(target=srv.serve_forever, name="rates", daemon=True).start()
    return srv
