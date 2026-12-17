"""Long-running read-only NOTUSDT qualification probe (issue #2). Never authenticates or trades.

Extends diagnostics/probe.py (whose per-minute `summary` it reuses) for multi-day runs:
  * survives disconnects with jittered backoff; each reconnect excludes its partial minute
  * append-only JSONL evidence file, so a killed run resumes and `report` re-aggregates
  * per-minute strict reconciliation plus BT/RPI-filtered variants (reported, never applied)
  * REST kline cross-check of every WebSocket confirmation
  * seq decreases, duplicate and late rates, exchange->local receive lag (offset corrected)
  * confirm->last-trade delay: how long after `confirm=true` trades of that minute still arrive,
    i.e. whether the service's 3 s finalization wait is long enough
  * server clock offset and RTT re-measured every 10 minutes

    python live_probe.py run --hours 72 --out probe.jsonl
    python live_probe.py report probe.jsonl
"""
import argparse, json, os, sys, threading, time
from collections import defaultdict
from decimal import Decimal as D
from pathlib import Path
from diagnostics.probe import summary
from market_transport import Backoff, BoundedReceiver, RestWorker, Overload, StreamStale, Cancelled

MINUTE = 60000
SERVICE_GRACE_MS = 3000      # not_service finalizes 3 s after the confirmation
PROBE_GRACE_MS = 15000       # the probe waits longer to measure what 3 s would miss
VARIANTS = ("all", "no_block", "no_rpi", "no_block_or_rpi")

def now_ms():
    return time.time_ns() // 1000000

def classify(minute):
    """MATCH only if every trade reconciles. A filtered variant matching is reported as such,
    it is evidence for a coordinator decision, not an automatic relaxation."""
    v = minute["variants"]
    if v["all"]["match"]:
        return "MATCH"
    for name in VARIANTS[1:]:
        if v[name]["match"]:
            return "MATCH_" + name.upper()
    return "MISMATCH"

class Reconciler:
    """Pure state machine; feed it frames and the clock. Emits JSON-serialisable events."""
    def __init__(self, symbol="NOTUSDT", grace_ms=PROBE_GRACE_MS):
        self.symbol, self.grace = symbol, grace_ms
        self.offset = 0                 # server - local, ms
        self.first = None               # first eligible full minute of this connection
        self.ticks = defaultdict(list)
        self.last_recv = {}             # minute -> local receive time of its newest trade
        self.pending = {}               # minute -> (kline, confirm_recv_ms)
        self.finalized = {}             # minute -> confirm_recv_ms (bounded)
        self.seen = {}                  # trade id -> minute (bounded to recent minutes)
        self.watermark = 0; self.last_seq = None
        self.counters = defaultdict(int)
        self.lags = []
    def connected(self, local_ms):
        self.first = ((local_ms + self.offset) // MINUTE + 1) * MINUTE
        self.ticks.clear(); self.pending.clear(); self.last_recv.clear()
        self.watermark = 0; self.last_seq = None
        return {"type": "connect", "at": local_ms, "first_minute": self.first}
    def disconnected(self, local_ms, reason):
        # Minutes in progress lost coverage: record them, never reconcile them.
        lost = sorted(set(self.ticks) | set(self.pending))
        self.ticks.clear(); self.pending.clear(); self.first = None
        return {"type": "disconnect", "at": local_ms, "reason": reason, "lost_minutes": lost}
    def trade(self, t, recv_ms):
        out = []
        try:
            ident = str(t["i"]); ts = int(t["T"]); p = D(str(t["p"])); v = D(str(t["v"]))
            if (not ident or not p.is_finite() or not v.is_finite() or p <= 0 or v <= 0
                    or t["S"] not in ("Buy", "Sell") or t.get("s", self.symbol) != self.symbol):
                raise ValueError
            for flag in ("BT", "RPI"):
                if t.get(flag) is not None and not isinstance(t[flag], bool):
                    raise ValueError
        except (KeyError, TypeError, ValueError, ArithmeticError):
            self.counters["malformed"] += 1
            return out
        self.counters["trades"] += 1
        m = ts // MINUTE * MINUTE
        if ident in self.seen:
            self.counters["duplicates"] += 1
            return out
        self.seen[ident] = m
        lag = recv_ms + self.offset - ts
        self.lags.append(lag)
        if ts < self.watermark:
            self.counters["out_of_order"] += 1
        self.watermark = max(self.watermark, ts)
        seq = t.get("seq")
        if seq is not None:
            try:
                seq = int(seq)
                if self.last_seq is not None and seq < self.last_seq:
                    self.counters["seq_decreases"] += 1
                self.last_seq = seq if self.last_seq is None else max(self.last_seq, seq)
            except (TypeError, ValueError):
                self.counters["malformed_seq"] += 1
        self.counters["block"] += t.get("BT") is True
        self.counters["rpi"] += t.get("RPI") is True
        if m in self.finalized:
            # Arrived after the probe's own (longer) finalization: a late trade.
            self.counters["late_after_finalize"] += 1
            out.append({"type": "late", "minute": m, "trade_ts": ts, "recv_ms": recv_ms,
                        "after_confirm_ms": recv_ms - self.finalized[m]})
            return out
        if self.first is not None and m >= self.first:
            self.ticks[m].append({"p": p, "v": v, "BT": t.get("BT") is True, "RPI": t.get("RPI") is True})
            self.last_recv[m] = recv_ms
        return out
    def kline(self, k, recv_ms):
        if k.get("confirm") is not True:
            return
        m = int(k["start"])
        if self.first is not None and m >= self.first and m not in self.finalized and m not in self.pending:
            self.pending[m] = (k, recv_ms)
    def due(self, local_ms):
        events = []
        for m in sorted(self.pending):
            k, confirmed = self.pending[m]
            if local_ms < confirmed + self.grace:
                continue
            del self.pending[m]
            rows = self.ticks.pop(m, [])
            r = summary(rows, k)
            last = self.last_recv.pop(m, None)
            r.update(type="minute", minute=m, confirm_recv_ms=confirmed,
                     last_trade_after_confirm_ms=(last - confirmed) if last is not None else None,
                     close=str(k.get("close")), open=str(k.get("open")))
            r["status"] = classify(r)
            # Would the service's 3 s wait have seen every trade of this minute?
            r["within_service_grace"] = last is None or last - confirmed <= SERVICE_GRACE_MS
            self.finalized[m] = confirmed
            events.append(r)
        # Bound memory for multi-day runs.
        horizon = (local_ms + self.offset) - 30 * MINUTE
        for m in [m for m in self.finalized if m < horizon]:
            del self.finalized[m]
        if len(self.seen) > 500000:
            self.seen = {i: m for i, m in self.seen.items() if m >= horizon}
        return events

def rest_kline(rest_url, minute, session=None):
    import requests
    s = session or requests
    r = s.get(rest_url + "/v5/market/kline", params=dict(category="linear", symbol="NOTUSDT", interval="1",
              start=minute, end=minute + MINUTE - 1, limit=1), timeout=(5, 15))
    r.raise_for_status(); j = r.json()
    if j.get("retCode") != 0:
        raise RuntimeError("retCode " + str(j.get("retCode")))
    rows = [x for x in j["result"]["list"] if int(x[0]) == minute]
    return rows[0] if rows else None

def server_time(rest_url, session=None):
    import requests
    s = session or requests
    sent = now_ms(); r = s.get(rest_url + "/v5/market/time", timeout=(5, 10)); got = now_ms()
    r.raise_for_status(); j = r.json()
    if j.get("retCode") != 0:
        raise RuntimeError("retCode " + str(j.get("retCode")))
    return {"offset_ms": int(j["time"]) - (sent + got) // 2, "rtt_ms": got - sent}

def compare_rest(event, row):
    if row is None:
        return {"rest": "MISSING"}
    o, h, l, c, v = (D(x) for x in row[1:6])
    ws = (D(event["open"]), D(event["expected_high"]), D(event["expected_low"]), D(event["close"]), D(event["expected_volume"]))
    return {"rest": "MATCH" if (o, h, l, c, v) == ws else "DIFFERENT",
            "rest_row": [str(x) for x in (o, h, l, c, v)]}

class Writer:
    def __init__(self, path):
        self.f = open(path, "a", encoding="utf-8")
    def __call__(self, event):
        self.f.write(json.dumps(event, default=str) + "\n"); self.f.flush()

def run(rest_url, ws_url, hours, out, cancel=None, connect=None, http=None, log=print, grace_ms=PROBE_GRACE_MS):
    """Real-time loop. connect/http are injectable for tests."""
    cancel = cancel or threading.Event()
    write = Writer(out) if isinstance(out, (str, Path)) else out
    if connect is None:
        import websocket
        connect = lambda: websocket.create_connection(ws_url, timeout=1)
    rec = Reconciler(grace_ms=grace_ms)
    worker = RestWorker(cancel=cancel)
    backoff = Backoff(1, 60)
    deadline = time.monotonic() + hours * 3600
    write({"type": "start", "at": now_ms(), "rest": rest_url, "ws": ws_url, "hours": hours, "pid": os.getpid()})
    clock_job = None; next_clock = 0; rest_jobs = []
    while not cancel.is_set() and time.monotonic() < deadline:
        receiver = BoundedReceiver(connect, ["publicTrade.NOTUSDT", "kline.1.NOTUSDT"], cancel=cancel)
        try:
            receiver.start()
            write(rec.connected(now_ms())); healthy_since = time.monotonic()
            while not cancel.is_set() and time.monotonic() < deadline:
                if time.monotonic() >= next_clock and clock_job is None:
                    clock_job = worker.submit(server_time, rest_url, http); next_clock = time.monotonic() + 600
                if clock_job is not None and clock_job.done():
                    try:
                        sample = clock_job.result(); rec.offset = sample["offset_ms"]
                        write(dict(sample, type="clock", at=now_ms()))
                    except Exception as e:
                        write({"type": "clock_error", "at": now_ms(), "error": type(e).__name__})
                    clock_job = None
                item = receiver.get(0.5)
                local = now_ms()
                if item is not None:
                    _, frame = item
                    if frame.get("success") is False:
                        raise RuntimeError("subscription rejected")
                    topic = frame.get("topic", "")
                    if topic == "publicTrade.NOTUSDT":
                        for t in frame.get("data") or []:
                            for e in rec.trade(t, local): write(e)
                    elif topic == "kline.1.NOTUSDT":
                        for k in frame.get("data") or []:
                            rec.kline(k, local)
                for e in rec.due(local):
                    rest_jobs.append((e, worker.submit(rest_kline, rest_url, e["minute"], http)))
                for e, job in [x for x in rest_jobs if x[1].done()]:
                    rest_jobs.remove((e, job))
                    try: e.update(compare_rest(e, job.result()))
                    except Exception as err: e.update(rest="ERROR", rest_error=type(err).__name__)
                    write(e)
                    log(f"{e['minute']} {e['status']} rest={e['rest']} delay={e['last_trade_after_confirm_ms']}")
                if time.monotonic() - healthy_since > 600:
                    backoff.reset()
        except Exception as e:      # any transport/handshake/proxy failure: record, back off, reconnect
            if cancel.is_set():
                break
            write(rec.disconnected(now_ms(), type(e).__name__ + ": " + str(e)[:200]))
        finally:
            receiver.close()
            write({"type": "transport", "at": now_ms(), **receiver.stats, "overflow": receiver.overflow})
        if not cancel.is_set() and time.monotonic() < deadline:
            delay = backoff.next(); write({"type": "backoff", "at": now_ms(), "seconds": round(delay, 3)})
            cancel.wait(delay)
    for e, job in rest_jobs:
        try: e.update(compare_rest(e, job.result(timeout=20)))
        except Exception as err: e.update(rest="ERROR", rest_error=type(err).__name__)
        write(e)
    worker.close()
    write({"type": "stop", "at": now_ms(), "counters": dict(rec.counters), "lags": quantiles(rec.lags)})

def quantiles(values, qs=(0.5, 0.95, 0.99)):
    if not values:
        return {}
    s = sorted(values)
    out = {f"p{int(q*100)}": s[min(len(s) - 1, int(q * len(s)))] for q in qs}
    out.update(max=s[-1], min=s[0], n=len(s))
    return out

def report(lines):
    """Aggregate a JSONL evidence file (possibly from several resumed runs)."""
    minutes = {}; counters = defaultdict(int); lags = []; disconnects = []; offsets = []; late = 0
    started = ended = None; overflow = 0
    for line in lines:
        if not line.strip():
            continue
        e = json.loads(line)
        kind = e.get("type"); at = e.get("at")
        if at is not None:
            started = at if started is None else min(started, at); ended = at if ended is None else max(ended, at)
        if kind == "minute":
            minutes[e["minute"]] = e
        elif kind == "late":
            late += 1
        elif kind == "disconnect":
            disconnects.append(e["reason"].split(":")[0])
        elif kind == "clock":
            offsets.append(e["offset_ms"])
        elif kind == "transport":
            overflow += bool(e.get("overflow"))
        elif kind == "stop":
            for k, v in e.get("counters", {}).items(): counters[k] += v
            if e.get("lags"): lags.append(e["lags"])
    status = defaultdict(int); rest = defaultdict(int)
    delays = [m["last_trade_after_confirm_ms"] for m in minutes.values() if m.get("last_trade_after_confirm_ms") is not None]
    for m in minutes.values():
        status[m["status"]] += 1; rest[m.get("rest", "PENDING")] += 1
    elapsed = ((ended - started) / MINUTE) if started is not None and ended is not None else 0
    n = len(minutes)
    beyond = sum(1 for m in minutes.values() if not m.get("within_service_grace", True))
    verdict = "INSUFFICIENT_DATA"
    if n and elapsed >= 72 * 60 * 0.95 and n >= elapsed * 0.9:
        if status.get("MATCH", 0) == n and not late and not beyond and rest.get("DIFFERENT", 0) == 0:
            verdict = "QUALIFIED_STRICT"
        else:
            verdict = "NOT_QUALIFIED"
    elif n and (status.get("MISMATCH", 0) or beyond or late):
        verdict = "NOT_QUALIFIED"
    return {"verdict": verdict, "elapsed_minutes": round(elapsed, 1), "reconciled_minutes": n,
            "coverage": round(n / elapsed, 4) if elapsed else 0, "status": dict(status), "rest_crosscheck": dict(rest),
            "late_after_finalize": late, "minutes_beyond_service_grace": beyond,
            "confirm_to_last_trade_ms": quantiles(delays), "disconnects": len(disconnects),
            "disconnect_causes": {c: disconnects.count(c) for c in sorted(set(disconnects))},
            "receiver_overflows": overflow, "clock_offset_ms": quantiles(offsets),
            "per_run_lag_ms": lags, "counters": dict(counters)}

def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--hours", type=float, default=72)
    r.add_argument("--out", default="live-probe.jsonl")
    r.add_argument("--rest", default=os.getenv("NOT_BYBIT_REST", "https://api.bybit.com"))
    r.add_argument("--ws", default=os.getenv("NOT_BYBIT_WS", "wss://stream.bybit.com/v5/public/linear"))
    s = sub.add_parser("report")
    s.add_argument("file")
    a = p.parse_args(argv)
    if a.cmd == "run":
        if not 0 < a.hours <= 24 * 14:
            p.error("hours must be in (0, 336]")
        cancel = threading.Event()
        try:
            run(a.rest, a.ws, a.hours, a.out, cancel)
        except KeyboardInterrupt:
            cancel.set()
        print(json.dumps(report(open(a.out, encoding="utf-8")), indent=2))
    else:
        result = report(open(a.file, encoding="utf-8"))
        print(json.dumps(result, indent=2))
        raise SystemExit(0 if result["verdict"] == "QUALIFIED_STRICT" else 1)

if __name__ == "__main__":
    main()
