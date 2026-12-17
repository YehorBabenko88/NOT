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
        if not p.is_finite() or not q.is_finite() or p <= 0 or q <= 0 or side not in ("Buy", "Sell"):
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
    price,target=D(price),D(target)
    if not (price.is_finite() and target.is_finite() and price>0 and target>0) or price == target:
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

def replay_interval(trade, candles, policy, since, through):
    """No synthetic certainty for boundary candles. A hit outside the observed
    time slice is unknowable from OHLC; record a separately labeled modeled loss.
    Closed interior minutes use a conservative STOP-first convention."""
    for row in candles:
        start,o,h,l,close=row[:5]
        if len(row)>5 and row[5]==0:
            continue # An exchange carry-forward candle is not an executable trade.
        partial=start<since or start+MINUTE>through
        if partial:
            hit = l<=trade["stop"]<=h or l<=trade["target"]<=h
            if trade["direction"]==1:
                hit=hit or l<=trade["stop"] or h>=trade["target"]
            else:
                hit=hit or h>=trade["stop"] or l<=trade["target"]
            guard=trade.get("funding_at")
            if hit or (guard and start<guard and start+MINUTE>guard-MINUTE and through>=guard-MINUTE):
                result=exit_trade(trade,trade["stop"],policy,True)
                return dict(result,reason="OUTAGE_AMBIGUOUS",quality="BOUNDARY_AMBIGUOUS",ts=max(start,since))
            continue
        guard=trade.get("funding_at")
        # A guard cannot be retrospectively executed before settlement if there were
        # no observed trades in its minute. Post-settlement execution must charge funding.
        result=settle_outage(dict(trade,funding_at=None),[(start,o,h,l,close)],policy,since)
        if guard and start>=guard-MINUTE:
            early=exit_trade(trade,o,policy)
            if early is None:
                x=execution(o,trade["direction"],policy,False)
                early=dict(exit=x,reason="FUNDING_GUARD",gain=net_return(trade["entry"],x,trade["direction"],policy.fee,trade.get("funding",ZERO)))
            result=dict(early,ts=start)
        if result:
            both=(l<=trade["stop"] and h>=trade["target"]) if trade["direction"]==1 else (h>=trade["stop"] and l<=trade["target"])
            quality="OHLC_GUARD" if result["reason"]=="FUNDING_GUARD" else "OHLC_BOTH" if both and result["reason"]=="STOP" else "OHLC_REPLAY"
            return dict(result,quality=quality)
    return None

def cluster_features(profile,rows):
    """Compact deterministic features, in contract quantity units."""
    if not profile:return {}
    bins=profile["bins"]; total=profile["buy"]+profile["sell"]
    signed={p:b-s for p,(b,s) in bins.items()}
    weighted=sum((p*(b+s) for p,(b,s) in bins.items()),ZERO)
    pos=max(signed,key=lambda p:(signed[p],-p))
    neg=min(signed,key=lambda p:(signed[p],p))
    # Contiguous value area expansion over observed price bins.
    prices=sorted(bins);i=j=prices.index(profile["volume_poc"])
    acc=sum(bins[prices[i]])
    while acc<total*D(".7") and (i>0 or j+1<len(prices)):
        left=sum(bins[prices[i-1]]) if i>0 else D(-1)
        right=sum(bins[prices[j+1]]) if j+1<len(prices) else D(-1)
        if left>=right:i-=1;acc+=left
        else:j+=1;acc+=right
    return {"vwap":str(weighted/total),"delta_ratio":str((profile["buy"]-profile["sell"])/total),
            "positive_poc":str(pos) if signed[pos]>0 else None,"negative_poc":str(neg) if signed[neg]<0 else None,
            "value_area_low":str(prices[i]),"value_area_high":str(prices[j]),"trade_count":len(rows),
            "largest_trade":str(max((q for _,q,_ in rows),default=ZERO))}
