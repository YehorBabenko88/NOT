"""Shadow research portfolios A–H (issue #4). Paper only, no orders, no production changes.

All portfolios replay the SAME ordered 1m bars and the SAME verified delta POCs; each holds at
most one position, independently. The engine keeps its own POC lifecycle (it does not read
the production `profiles` state), so research results cannot be shaped by live recoveries.

Timing (no lookahead)
  * POC of minute m is finalized at m+60s+3s; it enters the lifecycle on bar m+1, and bar m+1's
    range already counts as a touch (the production engine counts those trades too).
  * Decisions use only bar k's close and state up to bar k; the order fills at bar k+1's OPEN
    with modeled slippage. If k+1 is missing (gap) the order is cancelled. If at the fill price
    the target no longer meets the minimum net return, the fill is rejected and counted.
  * Exits from the fill bar on: open beyond stop fills at the open; a bar reaching both stop and
    target is a STOP (intrabar order unknown); target exits at the target price.
Censoring
  * A missing minute censors every open position (outcome unknown, excluded from returns and
    reported separately; `worst_case` counts them as stops) and every active POC.
  * POCs older than `horizon_ms` (7 d) expire; positions/POCs open at the end are censored.
Funding
  * Settlements every `funding_hours` from 00:00 UTC (an ASSUMPTION; NOTUSDT's interval must be
    checked). With the guard (default, like production) no entry within 2 min of settlement and
    an exit at the open of the minute before it; without the guard `funding_rate` is charged.
"""
from bisect import bisect_left, bisect_right, insort
from collections import deque
from dataclasses import dataclass, field, replace
from decimal import Decimal as D
import math, random
from not_core import Policy, candidate, execution, net_return, exit_trade

MINUTE = 60000
DAY = 86400000
ZERO = D(0)

@dataclass(frozen=True)
class Bar:
    minute: int; o: D; h: D; l: D; c: D; volume: D = D(1)

@dataclass(frozen=True)
class Poc:
    minute: int; target: D; signed_delta: D; volume: D = ZERO

@dataclass(frozen=True)
class Spec:
    name: str
    label: str
    stop_kind: str = "pct"          # "pct" | "atr"
    stop: D = D("0.03")             # fraction for pct, ATR multiple for atr
    minimum: D = D("0.01")
    delta_filter: bool = False
    trend_filter: bool = False
    time_stop_min: int = None
    atr_bounds: tuple = (D("0.005"), D("0.05"))

# Predeclared before any result was seen. Changing them means a new, separately reported experiment.
PORTFOLIOS = (
    Spec("A", "baseline: nearest naked delta POC, net >= 1%, fixed 3% stop"),
    Spec("B", "fixed 2% stop", stop=D("0.02")),
    Spec("C", "ATR stop 3 x ATR14 (0.5%..5%)", stop_kind="atr", stop=D(3)),
    Spec("D", "ATR stop 6 x ATR14 (0.5%..5%)", stop_kind="atr", stop=D(6)),
    Spec("E", "A + delta filter: target POC delta sign equals trade direction", delta_filter=True),
    Spec("F", "A + trend filter: long above EMA50(1m), short below", trend_filter=True),
    Spec("G", "A with net target >= 1.5%", minimum=D("0.015")),
    Spec("H", "A + 240 min time stop at bar close", time_stop_min=240),
)

@dataclass(frozen=True)
class Costs:
    fee: D = D("0.00055")
    slip: D = D("0.0002")
    funding_hours: int = 8
    funding_guard: bool = True
    funding_rate: D = ZERO          # charged per settlement only when the guard is off

    def policy(self, spec):
        return Policy(fee=self.fee, slip=self.slip, minimum=spec.minimum,
                      stop=spec.stop if spec.stop_kind == "pct" else D("0.03"))

def next_settlement(t, hours):
    step = hours * 3600000
    return (t // step + 1) * step

class _Indicators:
    def __init__(self):
        self.reset()
    def reset(self):
        self.prev_close = None; self.trs = []; self.ema = None; self.n = 0; self.sum = ZERO
    def update(self, bar):
        if self.prev_close is not None:
            self.trs.append(max(bar.h - bar.l, abs(bar.h - self.prev_close), abs(bar.l - self.prev_close)))
            if len(self.trs) > 14: self.trs.pop(0)
        self.prev_close = bar.c
        self.n += 1
        if self.n <= 50:
            self.sum += bar.c
            if self.n == 50: self.ema = self.sum / 50
        else:
            self.ema += D(2) / 51 * (bar.c - self.ema)
    def atr(self):
        return sum(self.trs, ZERO) / 14 if len(self.trs) == 14 else None

@dataclass
class _Position:
    spec: Spec; poc: Poc; direction: int; entry: D; target: D; stop: D; opened: int; decided: int
    decision_price: D; funding: D = ZERO; funding_through: int = 0

def simulate(bars, pocs, specs=PORTFOLIOS, costs=Costs(), horizon_ms=7 * DAY):
    """Returns {"trades": [...], "events": counters, "pocs": lifecycle counters}."""
    bars = sorted(bars, key=lambda b: b.minute)
    if any(b.minute%MINUTE or b.volume<0 for b in bars) or len({b.minute for b in bars})!=len(bars):
        raise ValueError("unique aligned 1m bars required")
    by_minute = {}
    for p in pocs:
        if p.minute%MINUTE:raise ValueError("unaligned minute POC")
        by_minute.setdefault(p.minute, []).append(p)
    active = []                      # sorted (target, minute) for range removal / nearest search
    arrival = deque()                # keys in minute order, for O(1) amortized expiry
    info = {}                        # (target, minute) -> Poc
    used = {s.name: set() for s in specs}
    positions, pending = {}, {}
    trades = []
    events = {s.name: dict(fill_rejected=0, cancelled_gap=0, blocked_funding=0) for s in specs}
    life = dict(added=0, touched=0, expired=0, censored=0)
    ind = _Indicators()
    policies = {s.name: costs.policy(s) for s in specs}

    def close(name, pos, raw_or_result, reason, t, censored=False):
        pol = policies[name]
        if censored:
            at_stop = exit_trade(dict(direction=pos.direction, stop=pos.stop, target=pos.target, entry=pos.entry, funding=pos.funding), pos.stop, pol)
            trades.append(dict(_trade(pos), reason=reason, closed=t, exit=None, gain=None, censored=True, stop_gain=at_stop["gain"]))
        else:
            r = raw_or_result
            trades.append(dict(_trade(pos), reason=r["reason"] if reason is None else reason,
                               closed=t, exit=r["exit"], gain=r["gain"], censored=False))
        del positions[name]

    def censor_all(t, reason):
        for name, pos in list(positions.items()):
            close(name, pos, None, reason, t, censored=True)
        life["censored"] += len(active); active.clear(); info.clear(); arrival.clear()
        for name in list(pending): events[name]["cancelled_gap"] += 1
        pending.clear()

    prev = None
    for bar in bars:
        if prev is not None and bar.minute != prev.minute + MINUTE:
            censor_all(prev.minute + MINUTE, "CENSORED_GAP"); ind.reset()
        # 1. Fill orders decided on the previous bar's close at this bar's open.
        for name, order in list(pending.items()):
            del pending[name]
            spec, poc = order["spec"], order["poc"]; pol = policies[name]
            if bar.volume==0:
                events[name]["fill_rejected"]+=1;continue
            sig = candidate(bar.o, poc.target, pol)
            if not sig or sig["direction"] != order["direction"]:
                events[name]["fill_rejected"] += 1; continue
            stop = sig["stop"]
            if spec.stop_kind == "atr":
                lo, hi = spec.atr_bounds
                dist = min(hi, max(lo, spec.stop * order["atr"] / sig["entry"]))
                stop = sig["entry"] * (1 - D(sig["direction"]) * dist)
            used[name].add(poc.minute)
            positions[name] = _Position(spec, poc, sig["direction"], sig["entry"], poc.target, stop,
                                        bar.minute, order["decided"], order["price"],funding_through=bar.minute//(costs.funding_hours*3600000)*(costs.funding_hours*3600000))
        # 2. Manage open positions on this bar (fill bar included, from its open).
        settle = next_settlement(bar.minute, costs.funding_hours)
        for name, pos in list(positions.items()):
            pol = policies[name]; t = dict(direction=pos.direction, stop=pos.stop, target=pos.target,
                                           entry=pos.entry, funding=pos.funding)
            if bar.volume==0:continue
            step=costs.funding_hours*3600000
            elapsed=max(0,(bar.minute-pos.funding_through)//step)
            if elapsed:
                pos.funding+=D(pos.direction)*costs.funding_rate*bar.o*elapsed
                pos.funding_through+=elapsed*step;t["funding"]=pos.funding
            if costs.funding_guard and (bar.minute == settle - MINUTE or elapsed):
                r = exit_trade(t, bar.o, pol)
                if r is None:
                    x = execution(bar.o, pos.direction, pol, False)
                    r = dict(exit=x, reason="FUNDING_GUARD", gain=net_return(pos.entry, x, pos.direction, pol.fee, pos.funding))
                close(name, pos, r, None, bar.minute); continue
            r = exit_trade(t, bar.o, pol)
            if r is None:
                worst, best = (bar.l, bar.h) if pos.direction == 1 else (bar.h, bar.l)
                if pos.direction * (worst - pos.stop) <= 0:
                    r = exit_trade(t, pos.stop, pol)
                elif pos.direction * (best - pos.target) >= 0:
                    r = exit_trade(t, pos.target, pol)
            if r:
                close(name, pos, r, None, bar.minute); continue
            if pos.spec.time_stop_min and bar.minute + MINUTE - pos.opened >= pos.spec.time_stop_min * MINUTE:
                x = execution(bar.c, pos.direction, pol, False)
                close(name, pos, dict(exit=x, reason="TIME_STOP", gain=net_return(pos.entry, x, pos.direction, pol.fee, pos.funding)),
                      None, bar.minute + MINUTE)
        # 3. POC lifecycle: add last minute's POCs, then remove everything this bar touched or expired.
        for p in by_minute.get(bar.minute - MINUTE, ()):
            key = (p.target, p.minute); insort(active, key); info[key] = p; arrival.append(key); life["added"] += 1
        # A gap from prior close to this open crosses levels even when neither
        # individual bar's traded range contains them.
        cross_low=min(bar.l,prev.c) if prev is not None and bar.minute==prev.minute+MINUTE else bar.l
        cross_high=max(bar.h,prev.c) if prev is not None and bar.minute==prev.minute+MINUTE else bar.h
        i, j = bisect_left(active, (cross_low, -1)), bisect_right(active, (cross_high, 1 << 62))
        if bar.volume>0:
            life["touched"] += j - i
            for key in active[i:j]: del info[key]
            del active[i:j]
        while arrival and arrival[0][1] < bar.minute - horizon_ms:
            key = arrival.popleft()
            if key in info:
                del info[key]; del active[bisect_left(active, key)]; life["expired"] += 1
        ind.update(bar)
        # 4. Decisions on this bar's close for flat portfolios; filled on the next bar's open.
        fill_at = bar.minute + MINUTE
        for spec in specs:
            name = spec.name
            if name in positions or name in pending or bar.volume==0:
                continue
            # Production: no entry within 2 min of settlement; +1 bar because fills are at bar opens.
            if next_settlement(fill_at, costs.funding_hours) - fill_at < 3 * MINUTE:
                events[name]["blocked_funding"] += 1; continue
            if spec.stop_kind == "atr" and ind.atr() is None: continue
            if spec.trend_filter and ind.ema is None: continue
            pick = _choose(spec, bar.c, active, info, used[name], policies[name], ind)
            if pick:
                pending[name] = dict(spec=spec, poc=pick[0], direction=pick[1], decided=bar.minute + MINUTE,
                                     price=bar.c, atr=ind.atr())
        prev = bar
    end = prev.minute + MINUTE if prev else 0
    for name, pos in list(positions.items()):
        close(name, pos, None, "CENSORED_END", end, censored=True)
    life["censored"] += len(active)
    return {"trades": trades, "events": events, "pocs": life}

def _choose(spec, price, active, info, used, pol, ind):
    """Nearest eligible POC beyond the minimum-return bounds on each side; nearest wins."""
    from not_core import target_bounds
    short_b, long_b = target_bounds(price, pol)
    best = []
    for direction, start, step in ((1, bisect_left(active, (long_b, -1)), 1),
                                   (-1, bisect_right(active, (short_b, 1 << 62)) - 1, -1)):
        k = start
        while 0 <= k < len(active):
            p = info[active[k]]; k += step
            if p.minute in used:
                continue
            if spec.delta_filter and (p.signed_delta > 0) != (direction == 1):
                continue
            if spec.trend_filter and ((price > ind.ema) != (direction == 1) or price == ind.ema):
                break
            if candidate(price, p.target, pol):
                best.append((abs(p.target - price), -p.minute, p, direction)); break
    if not best:
        return None
    best.sort(key=lambda x: (x[0], x[1]))
    return best[0][2], best[0][3]

def _trade(pos):
    return dict(portfolio=pos.spec.name, poc_minute=pos.poc.minute, decided=pos.decided, opened=pos.opened,
                direction=pos.direction, decision_price=pos.decision_price, entry=pos.entry,
                target=pos.target, stop=pos.stop, funding=pos.funding)

# ----------------------------------------------------------------------------- statistics
def bootstrap_ci(values, level=0.95, n=2000, seed=1):
    """Percentile bootstrap CI of the mean; deterministic for a given seed."""
    if len(values) < 2:
        return None
    rng = random.Random(seed); k = len(values); xs = [float(v) for v in values]
    means = sorted(sum(rng.choice(xs) for _ in range(k)) / k for _ in range(n))
    lo = means[int((1 - level) / 2 * n)]; hi = means[min(n - 1, int((1 + level) / 2 * n))]
    return (lo, hi)

def summarize(trades, notional=D(100), seed=1):
    closed = [t for t in trades if not t["censored"]]
    censored = [t for t in trades if t["censored"]]
    gains = [t["gain"] for t in closed]
    n = len(gains)
    out = dict(trades=n, censored=len(censored))
    if not n:
        return out
    mean = sum(gains, ZERO) / n
    wins = [g for g in gains if g > 0]; losses = [g for g in gains if g < 0]
    eq = peak = dd = ZERO
    for t in sorted(closed, key=lambda t: (t["closed"], t["opened"])):
        eq += t["gain"] * notional; peak = max(peak, eq); dd = max(dd, peak - eq)
    sd = math.sqrt(sum((float(g - mean)) ** 2 for g in gains) / (n - 1)) if n > 1 else None
    reasons = {}
    for t in closed: reasons[t["reason"]] = reasons.get(t["reason"], 0) + 1
    out.update(win_rate=len(wins) / n, expectancy=float(mean), stdev=sd,
               ci95_bootstrap=bootstrap_ci(gains, seed=seed),
               ci95_normal=(float(mean) - 1.96 * sd / math.sqrt(n), float(mean) + 1.96 * sd / math.sqrt(n)) if sd else None,
               profit_factor=float(sum(wins, ZERO) / -sum(losses, ZERO)) if losses else None,
               pnl=float(sum(gains, ZERO) * notional), max_drawdown=float(dd),
               avg_hold_min=sum(t["closed"] - t["opened"] for t in closed) / n / MINUTE, exits=reasons)
    if censored:
        # Worst case: every censored position would have hit its stop at the modeled stop price.
        out["worst_case_expectancy"] = float((sum(gains, ZERO) + sum((t["stop_gain"] for t in censored), ZERO)) / (n + len(censored)))
    return out

def walk_forward(trades, start, end, folds=5, min_trades=5, names=None):
    """Chronological folds by entry time. OOS selection: on fold i pick the portfolio with the
    best expectancy over folds < i (expanding window, >= min_trades), evaluate it on fold i.
    Specs are predeclared and not fitted, so this tests selection, not parameter fitting."""
    if end <= start or folds < 2:
        raise ValueError("need a positive range and at least 2 folds")
    width = (end - start) / folds
    fold = lambda t: min(folds - 1, int((t["opened"] - start) // width))
    names = names or sorted({t["portfolio"] for t in trades})
    table = {name: [[] for _ in range(folds)] for name in names}
    for t in trades:
        if not t["censored"] and t["portfolio"] in table and start <= t["opened"] < end:
            table[t["portfolio"]][fold(t)].append(t["gain"])
    mean = lambda xs: float(sum(xs, ZERO) / len(xs)) if xs else None
    rows = []; oos = []
    for i in range(folds):
        row = {"fold": i, "from": int(start + i * width), "to": int(start + (i + 1) * width),
               "expectancy": {n: mean(table[n][i]) for n in names}, "trades": {n: len(table[n][i]) for n in names}}
        if i:
            cutoff=start+i*width
            # A position opened in training but closed in validation has no known
            # outcome at selection time. Exclude it from training.
            past={n:[t["gain"] for t in trades if not t["censored"] and t["portfolio"]==n
                      and start<=t["opened"]<cutoff and t.get("closed",t["opened"])<cutoff] for n in names}
            ok = {n: mean(v) for n, v in past.items() if len(v) >= min_trades}
            if ok:
                pick = max(sorted(ok), key=lambda n: ok[n])
                row["selected"] = pick; oos.extend(table[pick][i])
        rows.append(row)
    return {"folds": rows, "oos_selected_expectancy": mean(oos), "oos_selected_trades": len(oos)}

def sensitivity(bars, pocs, specs=PORTFOLIOS, fee_mult=(D(0), D(1), D(2)), slip_mult=(D(0), D(1), D(2), D(4)),
                funding_rates=(D("-0.0005"), D("0.0001"), D("0.0005")), base=Costs()):
    grid = []
    for f in fee_mult:
        for s in slip_mult:
            c = replace(base, fee=base.fee * f, slip=base.slip * s)
            r = simulate(bars, pocs, specs, c)
            grid.append({"fee": str(c.fee), "slip": str(c.slip),
                         **{n: summarize([t for t in r["trades"] if t["portfolio"] == n]).get("expectancy") for n in (s_.name for s_ in specs)}})
    funding = []
    for rate in funding_rates:
        r = simulate(bars, pocs, specs, replace(base, funding_guard=False, funding_rate=rate))
        funding.append({"rate": str(rate), **{s.name: summarize([t for t in r["trades"] if t["portfolio"] == s.name]).get("expectancy") for s in specs}})
    return {"costs": grid, "funding_without_guard": funding}

def kaplan_meier(durations, events, horizons):
    """durations ms, events True=touched / False=censored. Returns survival S(h) per horizon
    (probability a POC is still untouched after h) and the median if reached."""
    data = sorted(zip(durations, events))
    at_risk = len(data); s = 1.0; curve = []; i = 0
    while i < len(data):
        t = data[i][0]; d = c = 0
        while i < len(data) and data[i][0] == t:
            d += data[i][1]; c += not data[i][1]; i += 1
        if d and at_risk:
            s *= 1 - d / at_risk
        curve.append((t, s)); at_risk -= d + c
    def at(h):
        v = 1.0
        for t, sv in curve:
            if t > h: break
            v = sv
        return v
    median = next((t for t, sv in curve if sv <= 0.5), None)
    return {"n": len(data), "events": sum(events), "survival": {str(h): round(at(h), 4) for h in horizons}, "median_ms": median}
