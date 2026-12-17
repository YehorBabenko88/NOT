"""Nonblocking market transport primitives (issue #2). Public data only; no orders, no keys.

Not yet wired into not_service.py: integration is a coordinator decision (see
docs/live_qualification.md). Every component fails closed: a full queue, a stale
stream or a dead socket is raised to the consumer, never silently dropped.

    BoundedReceiver  dedicated thread: recv -> JSON -> bounded queue; owns ping cadence
    RestWorker       dedicated thread for blocking HTTP; the market loop submits and polls futures
    Backoff          capped exponential backoff with full jitter, deterministic under a seed
    retrying         cancellable retry loop (waits on an Event, not time.sleep)
    FileCheckpoint   durable monotonic handoff point (atomic replace + fsync)
"""
import json, os, queue, random, threading, time
from concurrent.futures import Future
from pathlib import Path

class Overload(RuntimeError):
    """A bounded buffer was full. The consumer must treat the stream as broken (gap)."""
class StreamStale(RuntimeError):
    """No frame for longer than the stale limit (half-open connection)."""
class Cancelled(RuntimeError):
    """The shared cancellation event was set."""

def _timeout_errors():
    errors = [TimeoutError]
    try:
        import websocket
        errors.append(websocket.WebSocketTimeoutException)
    except ImportError:
        pass
    return tuple(errors)

class Backoff:
    """delay(n) = uniform(0, min(cap, base*2**n)) ("full jitter"); reset() after a healthy period."""
    def __init__(self, base=1.0, cap=60.0, rng=None):
        if not (0 < base <= cap):
            raise ValueError("require 0 < base <= cap")
        self.base, self.cap, self.attempt = base, cap, 0
        self.rng = rng or random.Random()
    def next(self):
        limit = min(self.cap, self.base * 2 ** self.attempt)
        self.attempt = min(self.attempt + 1, 62)
        return self.rng.uniform(0, limit)
    def reset(self):
        self.attempt = 0

def retrying(fn, cancel, backoff=None, attempts=5, retry_on=(Exception,)):
    """Call fn() until it succeeds; sleep with jittered backoff by waiting on `cancel`
    so a service stop interrupts the wait at once. Re-raises the last error."""
    backoff = backoff or Backoff(1, 16)
    for attempt in range(attempts):
        if cancel.is_set():
            raise Cancelled("cancelled before attempt")
        try:
            return fn()
        except retry_on:
            if attempt == attempts - 1:
                raise
            if cancel.wait(backoff.next()):
                raise Cancelled("cancelled during backoff")

class BoundedReceiver:
    """Reads a websocket on its own thread so slow database work never stalls the socket.

    connect() must return an object with send(str), recv() -> str and close(); recv must time
    out (raise TimeoutError or websocket.WebSocketTimeoutException) so cancellation and pings
    stay responsive. Frames are parsed on the receiver thread; a non-object frame is an error.
    get() returns (received_monotonic, frame) or None on timeout, and raises Overload,
    StreamStale or ConnectionError once the stream can no longer be trusted."""
    def __init__(self, connect, subscribe_args, maxsize=20000, ping_interval=15.0,
                 stale_after=30.0, cancel=None, clock=time.monotonic):
        if maxsize < 1:
            raise ValueError("maxsize must be positive")
        self.connect, self.args = connect, list(subscribe_args)
        self.queue = queue.Queue(maxsize)
        self.ping_interval, self.stale_after = ping_interval, stale_after
        self.cancel = cancel or threading.Event()
        self.clock = clock
        self.ws = None; self.thread = None
        self.error = None; self.overflow = False
        self.last_frame = None
        self.stats = dict(frames=0, max_depth=0, pings=0)
        self._stop = threading.Event()
    def start(self):
        self.ws = self.connect()
        self.ws.send(json.dumps({"op": "subscribe", "args": self.args}))
        self.last_frame = self.clock()
        self.thread = threading.Thread(target=self._run, name="market-receiver", daemon=True)
        self.thread.start()
        return self
    def _run(self):
        timeouts = _timeout_errors()
        last_ping = -1e18
        try:
            while not (self._stop.is_set() or self.cancel.is_set()):
                t = self.clock()
                if t - last_ping >= self.ping_interval:
                    self.ws.send(json.dumps({"op": "ping"}))
                    last_ping = t; self.stats["pings"] += 1
                try:
                    raw = self.ws.recv()
                except timeouts:
                    continue
                received = self.clock()
                frame = json.loads(raw)
                if not isinstance(frame, dict):
                    raise ValueError("unexpected stream frame")
                self.last_frame = received
                try:
                    self.queue.put_nowait((received, frame))
                except queue.Full:
                    # Fail closed: losing a public trade would corrupt the minute cluster.
                    self.overflow = True
                    return
                self.stats["frames"] += 1
                self.stats["max_depth"] = max(self.stats["max_depth"], self.queue.qsize())
        except Exception as e:      # socket closed, malformed JSON, send failure
            if not (self._stop.is_set() or self.cancel.is_set()):
                self.error = e
    def get(self, timeout=0.5):
        if self.overflow:
            raise Overload(f"receiver queue full ({self.queue.maxsize} frames)")
        if self.error is not None:raise ConnectionError(f"receiver stopped: {type(self.error).__name__}") from self.error
        if self.cancel.is_set():raise Cancelled("receiver cancelled")
        try:
            return self.queue.get(timeout=timeout)
        except queue.Empty:
            pass
        if self.error is not None:
            raise ConnectionError(f"receiver stopped: {type(self.error).__name__}") from self.error
        if self.cancel.is_set():
            raise Cancelled("receiver cancelled")
        if self.last_frame is not None and self.clock() - self.last_frame > self.stale_after:
            raise StreamStale(f"no frame for {self.stale_after:.0f}s")
        return None
    def depth(self):
        return self.queue.qsize()
    def close(self, timeout=5.0):
        self._stop.set()
        if self.ws is not None:
            try: self.ws.close()
            except Exception: pass
        if self.thread is not None:
            self.thread.join(timeout)

class RestWorker:
    """One background thread performs blocking HTTP so the market loop never waits on it.
    submit() returns a concurrent.futures.Future; a full job queue raises Overload.
    min_interval spaces requests (Bybit public rate limits); close() cancels pending jobs."""
    def __init__(self, maxsize=200, min_interval=0.12, cancel=None, clock=time.monotonic):
        self.jobs = queue.Queue(maxsize)
        self.min_interval = min_interval
        self.cancel = cancel or threading.Event()
        self.clock = clock
        self._stop = threading.Event()
        self._last = -1e18
        self.stats = dict(done=0, failed=0, cancelled=0)
        self.thread = threading.Thread(target=self._run, name="rest-worker", daemon=True)
        self.thread.start()
    def submit(self, fn, *args, **kwargs):
        if self._stop.is_set() or self.cancel.is_set():
            raise Cancelled("worker stopped")
        future = Future()
        try:
            self.jobs.put_nowait((future, fn, args, kwargs))
        except queue.Full:
            raise Overload(f"REST job queue full ({self.jobs.maxsize})") from None
        return future
    def _run(self):
        while True:
            try:
                job = self.jobs.get(timeout=0.2)
            except queue.Empty:
                if self._stop.is_set() or self.cancel.is_set():
                    return
                continue
            if job is None:
                return
            future, fn, args, kwargs = job
            if self._stop.is_set() or self.cancel.is_set():
                future.cancel(); self.stats["cancelled"] += 1
                continue
            if not future.set_running_or_notify_cancel():
                self.stats["cancelled"] += 1
                continue
            wait = self._last + self.min_interval - self.clock()
            if wait > 0 and self.cancel.wait(wait):
                future.set_exception(Cancelled("cancelled while rate limited")); continue
            if self._stop.is_set() or self.cancel.is_set():
                future.set_exception(Cancelled("worker stopped before request"));continue
            self._last = self.clock()
            try:
                future.set_result(fn(*args, **kwargs)); self.stats["done"] += 1
            except BaseException as e:
                future.set_exception(e); self.stats["failed"] += 1
    def pending(self):
        return self.jobs.qsize()
    def close(self, timeout=5.0):
        self._stop.set()
        while True:
            try:
                job = self.jobs.get_nowait()
            except queue.Empty:
                break
            if job is not None and job[0].cancel():
                self.stats["cancelled"] += 1
        try:
            self.jobs.put_nowait(None)
        except queue.Full:
            pass
        self.thread.join(timeout)

class FileCheckpoint:
    """Durable, monotonic handoff point {ts, trade_id, seq}. advance() refuses to move
    backwards (returns False) and survives power loss through write-fsync-replace."""
    def __init__(self, path):
        self.path = Path(path)
        self.current = self.load()
    def load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        if not isinstance(data, dict) or not isinstance(data.get("ts"), int) or not data.get("trade_id"):
            raise ValueError(f"corrupt checkpoint {self.path}")
        return data
    def advance(self, ts, trade_id, seq=None):
        if not isinstance(ts, int) or isinstance(ts, bool) or not trade_id:
            raise ValueError("checkpoint needs integer ts and trade id")
        cur = self.current
        if cur is not None and (ts < cur["ts"] or (seq is not None and cur.get("seq") is not None and seq < cur["seq"])):
            return False
        data = {"ts": ts, "trade_id": str(trade_id), "seq": seq}
        tmp = self.path.with_name(self.path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f); f.flush(); os.fsync(f.fileno())
        os.replace(tmp, self.path)
        self.current = data
        return True

PG_CHECKPOINT_SQL = ("INSERT INTO market_checkpoint VALUES (true,%s,%s,%s) ON CONFLICT(singleton) DO UPDATE "
                     "SET ts=excluded.ts,trade_id=excluded.trade_id,price=excluded.price WHERE market_checkpoint.ts<=excluded.ts")
def pg_advance_checkpoint(c, ts, trade_id, price):
    """Same monotonic upsert as the service uses, for a consumer running in its own transaction."""
    return c.execute(PG_CHECKPOINT_SQL, (ts, trade_id, price)).rowcount == 1
