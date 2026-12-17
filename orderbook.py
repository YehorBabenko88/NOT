"""Bybit V5 public L50 order book and depth-based paper execution (issue #3).
Read-only market data; there is no order endpoint anywhere in this module.

Message shape (public `orderbook.50.NOTUSDT`):
    {"topic": ..., "type": "snapshot"|"delta", "ts": ms, "cts": ms,
     "data": {"s": "NOTUSDT", "b": [[price, size], ...], "a": [...], "u": update_id, "seq": cross_seq}}
Rules applied (fail closed, OutOfSync means: drop the book and resubscribe):
  * a snapshot, or a delta with u == 1, resets the book
  * a delta before any snapshot, or with u <= previous u, is rejected
  * with strict_u=True a delta must have u == previous u + 1 (Bybit's contiguity guarantee for
    this stream is not verified here; the default only requires increase)
  * seq and cts must not decrease; size "0" deletes a level; negative/non-finite values reject
  * a crossed or locked book (best bid >= best ask) after an update is OutOfSync
  * depth is capped at `depth` levels per side (the stream maintains it; extra levels are trimmed)
Execution: fill_quote/fill_qty walk the opposite side. Insufficient visible depth raises
InsufficientDepth: a partial fill is never reported as a fill."""
from decimal import Decimal as D, ROUND_DOWN
import time

ZERO = D(0)

class OutOfSync(ValueError):
    """The local book can no longer be trusted; resubscribe for a new snapshot."""
class Stale(ValueError):
    """The book is older than the allowed age."""
class InsufficientDepth(ValueError):
    """Visible depth cannot fill the whole request."""

def _num(x, what):
    try:
        v = D(str(x))
    except ArithmeticError:
        raise OutOfSync(f"malformed {what}") from None
    if not v.is_finite() or v < 0:
        raise OutOfSync(f"invalid {what}")
    return v

class OrderBook:
    def __init__(self, symbol="NOTUSDT", depth=50, strict_u=False):
        self.symbol, self.depth, self.strict_u = symbol, depth, strict_u
        self.bids, self.asks = {}, {}
        self.u = self.seq = self.ts = self.cts = None
        self.synced = False
        self.stats = dict(snapshots=0, deltas=0, resets=0)

    def reset(self):
        self.bids.clear(); self.asks.clear()
        self.u = self.seq = self.ts = self.cts = None
        self.synced = False

    def apply(self,msg,received_ms=None):
        try:return self._apply(msg,received_ms)
        except (ValueError,TypeError,KeyError,ArithmeticError):
            self.reset()
            raise
    def _apply(self, msg, received_ms=None):
        """Apply one websocket message. Returns exchange-to-local latency (ms) if known."""
        kind = msg.get("type"); data = msg.get("data")
        if kind not in ("snapshot", "delta") or not isinstance(data, dict):
            raise OutOfSync("not an order book message")
        if data.get("s", self.symbol) != self.symbol:
            raise OutOfSync("wrong symbol")
        try:
            u = int(data["u"]); ts = int(msg["ts"])
        except (KeyError, TypeError, ValueError):
            raise OutOfSync("missing update id or timestamp") from None
        seq = data.get("seq"); cts = msg.get("cts")
        seq = int(seq) if seq is not None else None
        cts = int(cts) if cts is not None else None
        if kind == "snapshot" or u == 1:
            self.bids.clear(); self.asks.clear()
            self.stats["snapshots" if kind == "snapshot" else "resets"] += 1
        else:
            if not self.synced:
                raise OutOfSync("delta before snapshot")
            if u <= self.u or (self.strict_u and u != self.u + 1):
                raise OutOfSync(f"update id {u} after {self.u}")
            self.stats["deltas"] += 1
        if self.synced and kind == "delta" and u!=1:
            if seq is not None and self.seq is not None and seq < self.seq:
                raise OutOfSync("cross sequence decreased")
            if cts is not None and self.cts is not None and cts < self.cts:
                raise OutOfSync("matching engine time decreased")
        for side, book in (("b", self.bids), ("a", self.asks)):
            for level in data.get(side) or ():
                if not isinstance(level, (list, tuple)) or len(level) < 2:
                    raise OutOfSync("malformed level")
                price, size = _num(level[0], "price"), _num(level[1], "size")
                if price == 0:
                    raise OutOfSync("zero price")
                if size == 0:
                    book.pop(price, None)
                else:
                    book[price] = size
        self._trim()
        bid, ask = self.best_bid(), self.best_ask()
        if bid and ask and bid[0] >= ask[0]:
            self.synced = False
            raise OutOfSync(f"crossed book {bid[0]} >= {ask[0]}")
        self.u, self.ts = u, ts
        self.seq = seq if seq is not None else self.seq
        self.cts = cts if cts is not None else self.cts
        self.synced = True
        return None if received_ms is None else received_ms - ts

    def _trim(self):
        if len(self.bids) > self.depth:
            for p in sorted(self.bids)[:len(self.bids) - self.depth]: del self.bids[p]
        if len(self.asks) > self.depth:
            for p in sorted(self.asks, reverse=True)[:len(self.asks) - self.depth]: del self.asks[p]

    def best_bid(self):
        return (max(self.bids), self.bids[max(self.bids)]) if self.bids else None
    def best_ask(self):
        return (min(self.asks), self.asks[min(self.asks)]) if self.asks else None
    def mid(self):
        b, a = self.best_bid(), self.best_ask()
        return (b[0] + a[0]) / 2 if b and a else None
    def spread_bps(self):
        b, a = self.best_bid(), self.best_ask()
        return (a[0] - b[0]) / ((a[0] + b[0]) / 2) * 10000 if b and a else None
    def imbalance(self, levels=5):
        """(bid size - ask size) / total over the top `levels` of each side, in [-1, 1]."""
        bs = sum((self.bids[p] for p in sorted(self.bids, reverse=True)[:levels]), ZERO)
        as_ = sum((self.asks[p] for p in sorted(self.asks)[:levels]), ZERO)
        return (bs - as_) / (bs + as_) if bs + as_ else None
    def age_ms(self, now_ms=None):
        if self.ts is None:
            return None
        return (now_ms if now_ms is not None else time.time_ns() // 1000000) - self.ts
    def check(self, now_ms=None, max_age_ms=1000):
        """Raise unless the book is synced, two-sided and fresh."""
        if not self.synced or not self.bids or not self.asks:
            raise OutOfSync("book not synced or one-sided")
        age = self.age_ms(now_ms)
        if age<0:raise Stale("book is newer than execution event")
        if age > max_age_ms:
            raise Stale(f"book age {age} ms > {max_age_ms} ms")
        return age

    def levels(self, side):
        """Levels a taker order of `side` ("Buy"/"Sell") consumes, best first."""
        if side == "Buy":
            return [(p, self.asks[p]) for p in sorted(self.asks)]
        if side == "Sell":
            return [(p, self.bids[p]) for p in sorted(self.bids, reverse=True)]
        raise ValueError("side must be Buy or Sell")

def _result(book, side, filled, quote, used, fee):
    best = book.levels(side)[0][0]; mid = book.mid()
    vwap = quote / filled
    sign = 1 if side == "Buy" else -1
    return dict(side=side, qty=filled, quote=quote, vwap=vwap, levels=used,
                worst=book.levels(side)[used - 1][0], best=best,
                slippage_vs_best=sign * (vwap / best - 1), slippage_vs_mid=sign * (vwap / mid - 1),
                fee=quote * fee, book_u=book.u, book_ts=book.ts)

def fill_quote(book, side, notional, fee=D("0.00055"), qty_step=None, now_ms=None, max_age_ms=1000):
    """Market order for `notional` quote currency (USDT). qty is rounded down to qty_step,
    so the filled quote can be slightly below the request; it is never above it."""
    notional = D(str(notional))
    if notional <= 0:
        raise ValueError("notional must be positive")
    book.check(now_ms, max_age_ms)
    levels = book.levels(side)
    if notional > sum((p * q for p, q in levels), ZERO):
        raise InsufficientDepth(f"visible {side} depth cannot fill {notional} quote")
    remaining = notional; filled = ZERO; quote = ZERO; used = 0
    for price, size in levels:
        if remaining <= 0:
            break
        take = min(size, remaining / price)
        if qty_step:
            take = (take / qty_step).to_integral_value(ROUND_DOWN) * qty_step
        if take <= 0:
            break           # residue is below one qty step
        filled += take; quote += take * price; remaining -= take * price; used += 1
    if filled == 0:
        raise InsufficientDepth("request is below one quantity step")
    return _result(book, side, filled, quote, used, fee)

def fill_qty(book, side, qty, fee=D("0.00055"), now_ms=None, max_age_ms=1000):
    """Market order for an exact contract quantity (e.g. closing a position)."""
    qty = D(str(qty))
    if qty <= 0:
        raise ValueError("qty must be positive")
    book.check(now_ms, max_age_ms)
    remaining = qty; quote = ZERO; used = 0
    for price, size in book.levels(side):
        if remaining <= 0:
            break
        take = min(size, remaining)
        quote += take * price; remaining -= take; used += 1
    if remaining > 0:
        raise InsufficientDepth(f"visible {side} depth short by {remaining}")
    return _result(book, side, qty, quote, used, fee)

def round_trip(book_in, book_out, direction, notional, fee=D("0.00055"), qty_step=None, now_in=None, now_out=None, max_age_ms=1000):
    """Entry by quote notional, exit of the same quantity; net return on entry quote."""
    entry = fill_quote(book_in, "Buy" if direction == 1 else "Sell", notional, fee, qty_step, now_in, max_age_ms)
    exit_ = fill_qty(book_out, "Sell" if direction == 1 else "Buy", entry["qty"], fee, now_out, max_age_ms)
    gross = direction * (exit_["quote"] - entry["quote"])
    return dict(entry=entry, exit=exit_, gross=gross, fees=entry["fee"] + exit_["fee"],
                net_return=(gross - entry["fee"] - exit_["fee"]) / entry["quote"])
