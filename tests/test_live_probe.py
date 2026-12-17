"""Transport and long-run probe tests. All market frames here are SYNTHETIC fixtures shaped like
Bybit V5 public messages; they are not recorded exchange data and prove nothing about Bybit."""
import json, tempfile, threading, time, unittest
from pathlib import Path
from unittest.mock import patch
from market_transport import (Backoff, retrying, BoundedReceiver, RestWorker, FileCheckpoint,
                              Overload, StreamStale, Cancelled)
import live_probe
from live_probe import Reconciler, report, classify

FIXTURES = Path(__file__).with_name("fixtures") / "probe_frames.json"
M = 60000

class FakeWS:
    """recv() returns scripted frames, then times out (or raises `end`)."""
    def __init__(self, frames, end=None, delay=0.0, end_after=0.0):
        self.frames = list(frames); self.end = end; self.sent = []; self.closed = False; self.delay = delay
        self.end_at = time.monotonic() + end_after
    def send(self, s): self.sent.append(json.loads(s))
    def recv(self):
        if self.delay: time.sleep(self.delay)
        if self.frames: return self.frames.pop(0)
        if self.end and time.monotonic() >= self.end_at: raise self.end
        time.sleep(0.01); raise TimeoutError()
    def close(self): self.closed = True

class TransportTests(unittest.TestCase):
    def test_backoff_full_jitter_bounds_and_reset(self):
        import random
        b = Backoff(1, 8, random.Random(7))
        delays = [b.next() for _ in range(6)]
        for i, d in enumerate(delays):
            self.assertTrue(0 <= d <= min(8, 2 ** i))
        b.reset(); self.assertLessEqual(b.next(), 1)
        again = Backoff(1, 8, random.Random(7))
        self.assertEqual(delays, [again.next() for _ in range(6)])
        with self.assertRaises(ValueError): Backoff(0, 1)

    def test_retrying_is_cancellable(self):
        cancel = threading.Event(); calls = []
        def fail():
            calls.append(1); cancel.set(); raise OSError("down")
        with self.assertRaises(Cancelled): retrying(fail, cancel, Backoff(5, 5), attempts=3)
        self.assertEqual(len(calls), 1)          # did not sleep 5 s, did not retry
        n = iter([OSError(), OSError(), "ok"])
        def flaky():
            v = next(n)
            if isinstance(v, Exception): raise v
            return v
        self.assertEqual(retrying(flaky, threading.Event(), Backoff(0.001, 0.001)), "ok")

    def test_receiver_delivers_and_pings(self):
        ws = FakeWS([json.dumps({"topic": "x", "n": i}) for i in range(5)])
        r = BoundedReceiver(lambda: ws, ["publicTrade.NOTUSDT"], maxsize=10).start()
        got = []
        while len(got) < 5:
            item = r.get(1)
            if item: got.append(item[1]["n"])
        r.close()
        self.assertEqual(got, [0, 1, 2, 3, 4])
        self.assertEqual(ws.sent[0], {"op": "subscribe", "args": ["publicTrade.NOTUSDT"]})
        self.assertIn({"op": "ping"}, ws.sent)
        self.assertTrue(ws.closed)

    def test_receiver_overflow_fails_closed(self):
        ws = FakeWS([json.dumps({"n": i}) for i in range(50)])
        r = BoundedReceiver(lambda: ws, [], maxsize=3).start()
        time.sleep(0.2)
        with self.assertRaises(Overload): r.get(0.01)
        self.assertTrue(r.overflow); r.close()

    def test_receiver_errors_and_staleness(self):
        r = BoundedReceiver(lambda: FakeWS([], end=ConnectionResetError("rst")), []).start()
        time.sleep(0.1)
        with self.assertRaises(ConnectionError): r.get(0.05)
        r.close()
        r = BoundedReceiver(lambda: FakeWS(["[1,2]"]), []).start()
        time.sleep(0.1)
        with self.assertRaises(ConnectionError): r.get(0.05)
        r.close()
        r = BoundedReceiver(lambda: FakeWS([]), [], stale_after=0.15).start()
        self.assertIsNone(r.get(0.05))
        time.sleep(0.2)
        with self.assertRaises(StreamStale): r.get(0.05)
        r.close()

    def test_receiver_does_not_block_on_slow_consumer(self):
        # 200 frames arrive while the consumer is "busy"; none are lost while capacity remains.
        ws = FakeWS([json.dumps({"n": i}) for i in range(200)])
        r = BoundedReceiver(lambda: ws, [], maxsize=500).start()
        time.sleep(0.3)
        self.assertEqual(r.depth(), 200); self.assertFalse(r.overflow); r.close()

    def test_rest_worker(self):
        w = RestWorker(maxsize=2, min_interval=0.05)
        stamps = []
        def job(x):
            stamps.append(time.monotonic()); return x * 2
        a, b = w.submit(job, 1), w.submit(job, 2)
        self.assertEqual((a.result(2), b.result(2)), (2, 4))
        self.assertGreaterEqual(stamps[1] - stamps[0], 0.045)
        boom = w.submit(lambda: 1 / 0)
        with self.assertRaises(ZeroDivisionError): boom.result(2)
        gate = threading.Event()
        w.submit(gate.wait, 2)
        time.sleep(0.05)
        w.submit(job, 3); w.submit(job, 4)
        with self.assertRaises(Overload): w.submit(job, 5)
        queued = w.jobs.queue[-1][0]
        w.close(0.1); gate.set(); w.thread.join(3)
        self.assertTrue(queued.cancelled())
        with self.assertRaises(Cancelled): w.submit(job, 6)

    def test_file_checkpoint_monotonic_and_durable(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "cp.json"
            cp = FileCheckpoint(path)
            self.assertIsNone(cp.current)
            self.assertTrue(cp.advance(100, "a", 5))
            self.assertFalse(cp.advance(99, "b"))
            self.assertFalse(cp.advance(100, "c", 4))
            self.assertTrue(cp.advance(100, "d", 6))
            self.assertEqual(FileCheckpoint(path).current, {"ts": 100, "trade_id": "d", "seq": 6})
            self.assertEqual(sorted(p.name for p in Path(d).iterdir()), ["cp.json"])
            path.write_text("{}")
            with self.assertRaises(ValueError): FileCheckpoint(path)
            with self.assertRaises(ValueError): cp.advance(1.5, "x")

def frames():
    return json.loads(FIXTURES.read_text())

class ReconcilerTests(unittest.TestCase):
    def feed(self, rec, fx, connect_ms):
        rec.connected(connect_ms)
        out = []
        for f in fx["frames"]:
            if f["topic"].startswith("publicTrade"):
                for t in f["data"]: out += rec.trade(t, f["recv"])
            else:
                for k in f["data"]: rec.kline(k, f["recv"])
            out += rec.due(f["recv"])
        out += rec.due(fx["end"])
        return out

    def test_fixture_minutes(self):
        fx = frames(); rec = Reconciler(grace_ms=5000)
        out = self.feed(rec, fx, fx["connect"])
        minutes = {e["minute"]: e for e in out if e["type"] == "minute"}
        b = fx["base"]
        # The partial minute before `first` is excluded entirely.
        self.assertNotIn(b - M, minutes)
        self.assertEqual(minutes[b]["status"], "MATCH")
        self.assertTrue(minutes[b]["within_service_grace"])
        # Block trade excluded from the kline: reported as a variant, not accepted.
        self.assertEqual(minutes[b + M]["status"], "MATCH_NO_BLOCK")
        self.assertFalse(minutes[b + M]["variants"]["all"]["match"])
        # A trade arriving 4 s after confirm: inside the probe grace, outside the service's 3 s.
        self.assertEqual(minutes[b + 2 * M]["last_trade_after_confirm_ms"], 4000)
        self.assertFalse(minutes[b + 2 * M]["within_service_grace"])
        self.assertEqual(rec.counters["duplicates"], 1)
        self.assertEqual(rec.counters["malformed"], 1)
        self.assertEqual(rec.counters["seq_decreases"], 1)
        late = [e for e in out if e["type"] == "late"]
        self.assertEqual([e["minute"] for e in late], [b])

    def test_disconnect_discards_in_progress_minute(self):
        rec = Reconciler(grace_ms=0); base = 10 * M
        rec.connected(base - 1000)
        rec.trade({"i": "1", "T": base + 10, "p": "1", "v": "1", "S": "Buy"}, base + 20)
        ev = rec.disconnected(base + 30000, "OSError: x")
        self.assertEqual(ev["lost_minutes"], [base])
        self.assertEqual(rec.due(base + 10 * M), [])

    def test_classify_order(self):
        v = {n: {"match": False} for n in live_probe.VARIANTS}
        self.assertEqual(classify({"variants": v}), "MISMATCH")
        v["no_rpi"]["match"] = True
        self.assertEqual(classify({"variants": v}), "MATCH_NO_RPI")

class FakeHTTP:
    def __init__(self, rows): self.rows = rows; self.calls = []
    def get(self, url, params=None, timeout=None):
        self.calls.append(url)
        class R:
            def raise_for_status(s): pass
        r = R()
        if url.endswith("/time"):
            r.json = lambda: {"retCode": 0, "time": str(live_probe.now_ms())}
        else:
            m = params["start"]
            r.json = lambda: {"retCode": 0, "result": {"list": [self.rows[m]] if m in self.rows else []}}
        return r

class RunTests(unittest.TestCase):
    def test_run_survives_disconnect_and_reports(self):
        real = time.time_ns() // 1000000
        base = (real // M + 2) * M
        shift = base - 300 - real              # the probe "starts" 300 ms before a minute boundary
        clock = lambda: time.time_ns() // 1000000 + shift
        def trade(i, t, p, v, side="Buy"):
            return {"i": str(i), "T": t, "p": p, "v": v, "S": side, "s": "NOTUSDT", "BT": False, "RPI": False}
        good = [json.dumps({"topic": "publicTrade.NOTUSDT", "data": [trade(1, base + 1000, "0.006", "10"), trade(2, base + 2000, "0.0061", "5", "Sell")]}),
                json.dumps({"topic": "kline.1.NOTUSDT", "data": [{"start": base, "open": "0.006", "high": "0.0061", "low": "0.006",
                                                                 "close": "0.0061", "volume": "15", "confirm": True}]})]
        http = FakeHTTP({base: [str(base), "0.006", "0.0061", "0.006", "0.0061", "15", "0"]})
        out = []
        with patch("live_probe.now_ms", clock), patch("live_probe.Backoff", lambda *a: Backoff(0.01, 0.02)):
            # Disconnect the first socket once its frames are consumed, to exercise reconnect.
            seq = iter([FakeWS(good, delay=0.05, end=ConnectionResetError("rst"), end_after=0.8), FakeWS([], end=ConnectionResetError("rst")), FakeWS([])])
            live_probe.run("http://rest", "ws://x", 2.5 / 3600, out.append, connect=lambda: next(seq), http=http,
                           log=lambda *a: None, grace_ms=100)
        types = [e["type"] for e in out]
        self.assertIn("disconnect", types)
        self.assertGreaterEqual(types.count("connect"), 2)
        minute = [e for e in out if e["type"] == "minute"]
        self.assertEqual(len(minute), 1)
        self.assertEqual((minute[0]["status"], minute[0]["rest"]), ("MATCH", "MATCH"))
        r = report(json.dumps(e, default=str) for e in out)
        self.assertEqual(r["status"], {"MATCH": 1})
        self.assertEqual(r["verdict"], "INSUFFICIENT_DATA")     # seconds, not 72 hours
        self.assertGreaterEqual(r["disconnects"], 1)

    def test_connect_failures_are_retried_not_fatal(self):
        class HandshakeRefused(Exception): pass       # e.g. websocket.WebSocketProxyException
        attempts = []
        def connect():
            attempts.append(1); raise HandshakeRefused("proxy 403")
        out = []
        with patch("live_probe.Backoff", lambda *a: Backoff(0.01, 0.02)):
            live_probe.run("http://rest", "ws://x", 0.5 / 3600, out.append, connect=connect,
                           http=FakeHTTP({}), log=lambda *a: None)
        self.assertGreater(len(attempts), 3)
        self.assertTrue(all("HandshakeRefused" in e["reason"] for e in out if e["type"] == "disconnect"))
        self.assertEqual(out[-1]["type"], "stop")
    def test_report_verdicts(self):
        start = 0
        def minute(m, status="MATCH", within=True):
            return json.dumps({"type": "minute", "minute": m, "status": status, "rest": "MATCH",
                               "within_service_grace": within, "last_trade_after_confirm_ms": 100})
        lines = [json.dumps({"type": "start", "at": start}), json.dumps({"type": "stop", "at": start + 72 * 60 * M, "counters": {}})]
        lines += [minute(i * M) for i in range(72 * 60)]
        self.assertEqual(report(lines)["verdict"], "QUALIFIED_STRICT")
        lines.append(minute(5 * M, within=False))
        self.assertEqual(report(lines)["verdict"], "NOT_QUALIFIED")

if __name__ == "__main__":
    unittest.main()
