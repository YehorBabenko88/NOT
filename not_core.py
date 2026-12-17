"""Deterministic paper trading primitives. No exchange order API."""
from dataclasses import dataclass
from decimal import Decimal as D
from collections import defaultdict
from datetime import datetime, timezone

MINUTE = 60000
ZERO = D(0)

@dataclass(frozen=True)
class Policy:
    fee: D = D("0.00055")
    slip: D = D("0.0002")
    minimum: D = D("0.01")
    stop: D = D("0.03")
    notional: D = D("100")
    warmup: int = 10

    def __post_init__(self):
        if not (ZERO <= self.fee < D(".01") and ZERO <= self.slip < D(".01")
                and self.minimum >= D(".01") and ZERO < self.stop < 1
                and self.notional > 0 and self.warmup >= 10):
            raise ValueError("Invalid paper trading policy")

def cluster(rows):
    """Rows: price, positive quantity, aggressor Buy/Sell. Exact decimal prices."""
    bins = defaultdict(lambda: [ZERO, ZERO])
    for p, q, side in rows:
        p, q = D(p), D(q)
        if p <= 0 or q <= 0 or side not in ("Buy", "Sell"):
            raise ValueError("Invalid trade")
        bins[p][side == "Sell"] += q
    if not bins:
        return None
    vp = max(bins, key=lambda p: (sum(bins[p]), -p))
    dp = max(bins, key=lambda p: (abs(bins[p][0]-bins[p][1]), sum(bins[p]), -p))
    buy = sum((x[0] for x in bins.values()), ZERO)
    sell = sum((x[1] for x in bins.values()), ZERO)
    return dict(volume_poc=vp, delta_poc=dp, delta_at_poc=bins[dp][0]-bins[dp][1],
                buy=buy, sell=sell, bins=bins)

def crossed(a, b, level):
    return min(a,b) <= level <= max(a,b)

def execution(price, direction, policy, entry):
    return price * (1 + D(direction if entry else -direction)*policy.slip)

def net_return(entry, exit, direction, fee, funding=ZERO):
    return (D(direction)*(exit-entry)-fee*(entry+exit)-funding)/entry

def candidate(price, target, policy=Policy()):
    if price == target:
        return None
    direction = 1 if target > price else -1
    entry = execution(price,direction,policy,True)
    exit = execution(target,direction,policy,False)
    gain = net_return(entry,exit,direction,policy.fee)
    if gain < policy.minimum:
        return None
    return dict(direction=direction, entry=entry, target=target,
                stop=entry*(1-D(direction)*policy.stop), potential=gain)

def exit_trade(trade, price, policy, outage=False):
    direction = trade["direction"]
    stop, target = trade["stop"], trade["target"]
    if outage:
        raw = stop
        reason = "OUTAGE_STOP"
    elif direction*(price-stop) <= 0:
        raw, reason = price, "STOP"
    elif direction*(price-target) >= 0:
        raw, reason = target, "TARGET"
    else:
        return None
    exit = execution(raw,direction,policy,False)
    gain = net_return(trade["entry"],exit,direction,policy.fee,
                      trade.get("funding",ZERO))
    return dict(exit=exit, reason=reason, gain=gain)

def settle_outage(trade, candles, policy, since):
    """Replay an unmonitored interval with exchange 1m OHLC: (start,o,h,l,c) ascending.
    Conservative: a candle reaching both stop and target is a STOP; an open beyond
    the stop fills at that open; the funding guard exits at the open of the minute
    before settlement. Returns None if the position survives the interval.
    Coverage (contiguous minutes) must be checked by the caller."""
    direction, stop, target = trade["direction"], trade["stop"], trade["target"]
    funding_at = trade.get("funding_at")
    for start, o, h, l, c in candles:
        at = max(start, since)
        if funding_at and start >= funding_at - MINUTE:
            result = exit_trade(trade, o, policy)
            if result is None:
                exit = execution(o, direction, policy, False)
                result = dict(exit=exit, reason="FUNDING_GUARD",
                              gain=net_return(trade["entry"], exit, direction, policy.fee))
            return dict(result, ts=at)
        result = exit_trade(trade, o, policy)
        if result is None:
            worst, best = (l, h) if direction == 1 else (h, l)
            if direction*(worst-stop) <= 0:
                result = exit_trade(trade, stop, policy)
            elif direction*(best-target) >= 0:
                result = exit_trade(trade, target, policy)
        if result:
            return dict(result, ts=at)
    return None

def indicators(closes, periods=(9,20,50,100,200)):
    """Chronologically ordered closed candles only; SMA/EMA seeded by SMA."""
    values = list(map(D,closes))
    result = {}
    for n in periods:
        if len(values) < n:
            continue
        ema = sum(values[:n])/n
        alpha = D(2)/(n+1)
        for v in values[n:]:
            ema += alpha*(v-ema)
        result[n] = (sum(values[-n:])/n, ema)
    return result

def untouched_extrema(candles):
    """Old highs/lows remain valid only if all later ranges stay on original side.
    Rows ordered oldest first: (start, high, low). O(n), not O(n^2)."""
    hi = lo = None
    out = []
    for t,h,l in reversed(list(candles)):
        if hi is None or h > hi:
            out.append((t,"HIGH",h))
        if lo is None or l < lo:
            out.append((t,"LOW",l))
        hi = h if hi is None else max(hi,h)
        lo = l if lo is None else min(lo,l)
    return out

def target_bounds(price, policy=Policy()):
    """Indexable raw-price bounds; candidate() remains the final exact gate."""
    f,s,m=policy.fee,policy.slip,policy.minimum
    short=price*(1-s)*(1-m-f)/((1+f)*(1+s))
    long=price*(1+s)*(1+m+f)/((1-f)*(1-s))
    return short,long
