"""Read-only research reports (issue #4): shadow portfolios A–H, walk-forward, cost and funding
sensitivity, and POC touch survival. Never writes to the database (READ ONLY transaction).

    python research_report.py --dsn DSN [--days 30] [--json report.json] [--no-sensitivity]

Telegram integration (coordinator): `telegram_summary(conn, days=30)` returns plain text
(< 3800 chars) built from the same report; it opens its own read-only transaction.
"""
import argparse, json, time
from decimal import Decimal as D
from experiment_engine import (Bar, Poc, PORTFOLIOS, Costs, simulate, summarize, walk_forward, sensitivity,
                               kaplan_meier, MINUTE, DAY)

HORIZONS = (5 * MINUTE, 15 * MINUTE, 60 * MINUTE, 240 * MINUTE, DAY, 7 * DAY)
DISTANCE_BUCKETS = ((D(0), D("0.005")), (D("0.005"), D("0.01")), (D("0.01"), D("0.02")), (D("0.02"), D(10)))

def now_ms():
    return time.time_ns() // 1000000

def load(c, start, end):
    """Bars and verified POCs in [start, end). Only POCs whose source minute matched at
    finalization and was never revised by a late trade are research inputs."""
    bars = [Bar(r["start_ms"], r["o"], r["h"], r["l"], r["c"],r["v"]) for r in c.execute(
        "SELECT start_ms,o,h,l,c,v FROM candles WHERE tf='1' AND start_ms>=%s AND start_ms<%s ORDER BY start_ms", (start, end))]
    pocs = [Poc(r["minute"], r["target"], r["signed_delta"], r["volume"]) for r in c.execute(
        "SELECT minute,target,signed_delta,volume FROM poc_research WHERE data_quality='MATCH_AT_FINALIZATION' "
        "AND minute>=%s AND minute<%s ORDER BY minute", (start, end))]
    survival = c.execute(
        "SELECT minute,target,reference_close,signed_delta,first_touch_ms,censored_ms,last_observed_ms FROM poc_research "
        "WHERE data_quality='MATCH_AT_FINALIZATION' AND minute>=%s AND minute<%s", (start, end)).fetchall()
    return bars, pocs, survival

def survival_report(rows, t_end):
    def duration(r):
        born = r["minute"] + MINUTE
        if r["first_touch_ms"] is not None and r["first_touch_ms"]<=t_end:
            return max(0, r["first_touch_ms"] - born), True
        stop = min(t_end,r["censored_ms"] or r["last_observed_ms"] or born)
        return max(0, stop - born), False
    out = {"all": kaplan_meier(*zip(*map(duration, rows)), HORIZONS) if rows else None, "by_distance": {}, "by_delta_side": {}}
    for lo, hi in DISTANCE_BUCKETS:
        sub = [r for r in rows if lo <= abs(r["target"] - r["reference_close"]) / r["reference_close"] < hi]
        if sub:
            out["by_distance"][f"{lo*100}-{hi*100}%"] = kaplan_meier(*zip(*map(duration, sub)), HORIZONS)
    for name, pred in (("delta_toward_price", lambda r: (r["signed_delta"] > 0) == (r["target"] < r["reference_close"])),
                       ("delta_away_from_price", lambda r: (r["signed_delta"] > 0) != (r["target"] < r["reference_close"]))):
        sub = [r for r in rows if pred(r)]
        if sub:
            out["by_delta_side"][name] = kaplan_meier(*zip(*map(duration, sub)), HORIZONS)
    return out

def build(c, days=30, end=None, with_sensitivity=True, costs=Costs(), folds=5):
    end = end or now_ms() // MINUTE * MINUTE
    start = end - days * DAY
    with c.transaction():
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        bars, pocs, surv = load(c, start, end)
    result = simulate(bars, pocs, PORTFOLIOS, costs)
    trades = result["trades"]
    per = {s.name: dict(label=s.label, **summarize([t for t in trades if t["portfolio"] == s.name]),
                        **result["events"][s.name]) for s in PORTFOLIOS}
    report = {"generated_ms": now_ms(), "from_ms": start, "to_ms": end, "bars": len(bars), "pocs": len(pocs),
              "assumptions": {"fee": str(costs.fee), "slip": str(costs.slip), "funding_hours": costs.funding_hours,
                              "funding_guard": costs.funding_guard, "fill": "next nonempty 1m open (zero-volume pending rejected)", "ambiguous_bar": "STOP first"},
              "poc_lifecycle": result["pocs"], "portfolios": per,
              "walk_forward": walk_forward(trades, start, end, folds) if bars else None,
              "survival": survival_report(surv, end)}
    if with_sensitivity and bars:
        report["sensitivity"] = sensitivity(bars, pocs, PORTFOLIOS, base=costs)
    return report

def _pct(x):
    return "—" if x is None else f"{x*100:.3f}%"

def telegram_text(r):
    lines = [f"Исследование (shadow, paper) за {round((r['to_ms']-r['from_ms'])/DAY)} дн.",
             f"Свечей 1m: {r['bars']}, проверенных POC: {r['pocs']}"]
    for name, p in r["portfolios"].items():
        if not p.get("trades"):
            lines.append(f"{name}: сделок нет (цензурировано {p.get('censored', 0)})"); continue
        ci = p.get("ci95_bootstrap")
        lines.append(f"{name}: n={p['trades']} win={p['win_rate']*100:.1f}% E={_pct(p['expectancy'])}"
                     + (f" CI[{_pct(ci[0])};{_pct(ci[1])}]" if ci else "")
                     + f" DD={p['max_drawdown']:.2f} цензур={p['censored']}")
    wf = r.get("walk_forward") or {}
    if wf.get("oos_selected_trades"):
        lines.append(f"Walk-forward OOS выбор: E={_pct(wf['oos_selected_expectancy'])} (n={wf['oos_selected_trades']})")
    s = (r.get("survival") or {}).get("all")
    if s:
        lines.append("POC не тронут через 15м/1ч/24ч: " + "/".join(f"{s['survival'][str(h)]*100:.0f}%" for h in (15*MINUTE, 60*MINUTE, DAY)))
    lines.append("Без live-ордеров; доверительные интервалы при малом n ненадёжны.")
    return "\n".join(lines)[:3800]

def telegram_summary(c, days=30):
    return telegram_text(build(c, days, with_sensitivity=False))

def main(argv=None):
    import psycopg
    from psycopg.rows import dict_row
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dsn", required=True); p.add_argument("--days", type=float, default=30)
    p.add_argument("--json"); p.add_argument("--no-sensitivity", action="store_true")
    a = p.parse_args(argv)
    with psycopg.connect(a.dsn, row_factory=dict_row, autocommit=True) as c:
        r = build(c, a.days, with_sensitivity=not a.no_sensitivity)
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f: json.dump(r, f, indent=2, default=str)
    print(telegram_text(r))

if __name__ == "__main__":
    main()
