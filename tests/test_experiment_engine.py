"""Shadow experiment tests on SYNTHETIC bars (not market data)."""
import os, unittest
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
import experiment_engine as ee
from experiment_engine import Bar, Poc, Spec, Costs, simulate, summarize, walk_forward, kaplan_meier, bootstrap_ci, MINUTE, DAY
from not_core import Policy, candidate

T0 = 1000 * 8 * 3600000 + 3600000          # one hour after a funding settlement

def flat(n, start=0, price=100, wiggle=D("0.1")):
    p = D(price)
    return [Bar(T0 + (start + i) * MINUTE, p, p + wiggle, p - wiggle, p) for i in range(n)]

def at(i):
    return T0 + i * MINUTE

def bar(i, o, h, l, c):
    return Bar(at(i), D(o), D(h), D(l), D(c))

A = (ee.PORTFOLIOS[0],)

def only(result, name="A"):
    return [t for t in result["trades"] if t["portfolio"] == name]

class EngineTests(unittest.TestCase):
    def test_long_to_target_timing_and_return(self):
        bars = flat(5) + [bar(5, 100, "102.5", "99.9", 102)] + flat(3, 6, 102)
        r = simulate(bars, [Poc(at(0), D(102), D(5))], A)
        (t,) = only(r)
        self.assertEqual((t["decided"], t["opened"]), (at(2), at(2)))   # decided on bar 1 close, filled bar 2 open
        self.assertEqual(t["entry"], D(100) * (1 + Costs().slip))
        self.assertEqual((t["reason"], t["closed"]), ("TARGET", at(5)))
        self.assertEqual(t["gain"], candidate(D(100), D(102), Policy())["potential"])

    def test_empty_minute_cannot_fill(self):
        bars=flat(2)+[replace(bar(2,100,100,100,100),volume=D(0))]+flat(3,3)
        r=simulate(bars,[Poc(at(0),D(102),D(5))],A)
        self.assertGreaterEqual(r["events"]["A"]["fill_rejected"],1)
        self.assertTrue(all(t["opened"]!=at(2) for t in only(r)))
    def test_no_lookahead(self):
        bars = flat(5) + [bar(5, 100, "102.5", "99.9", 102)] + flat(30, 6, 102) + [bar(36, 102, 102, "97.9", 98)] + flat(10, 37, 98)
        pocs = [Poc(at(0), D(102), D(5)), Poc(at(10), D(98), D(-5)), Poc(at(20), D(105), D(3))]
        full = simulate(bars, pocs)
        for cut in range(3, len(bars)):
            part = simulate(bars[:cut], pocs)
            key = lambda t: (t["portfolio"], t["poc_minute"], t["decided"], t["opened"], t["entry"])
            done = lambda r: {key(t) for t in r["trades"] if t["opened"] < at(cut) and not t["censored"] and t["closed"] < at(cut)}
            self.assertTrue(done(part) <= {key(t) for t in full["trades"]}, cut)

    def test_stop_first_when_bar_spans_both(self):
        bars = flat(5) + [bar(5, 100, 103, 96, 100)] + flat(2, 6)
        (t,) = only(simulate(bars, [Poc(at(0), D(102), D(5))], A))
        self.assertEqual(t["reason"], "STOP"); self.assertLess(t["gain"], D("-0.03"))

    def test_gap_censors_positions_and_pocs(self):
        bars = flat(5) + flat(5, 7)          # minutes 5 and 6 missing
        r = simulate(bars, [Poc(at(0), D(102), D(5)), Poc(at(1), D(110), D(5))], A)
        (t,) = only(r)
        self.assertTrue(t["censored"]); self.assertEqual(t["reason"], "CENSORED_GAP")
        self.assertEqual(r["pocs"]["censored"], 2)          # both lifecycles end unknown, used or not
        s = summarize(r["trades"])
        self.assertEqual((s["trades"], s["censored"]), (0, 1))

    def test_fill_rejected_when_open_jumps_toward_target(self):
        bars = flat(2) + [bar(2, "101.5", "101.6", "101.4", "101.5")] + flat(3, 3, "101.5")
        r = simulate(bars, [Poc(at(0), D(102), D(5))], A)
        self.assertEqual(only(r), [])
        self.assertEqual(r["events"]["A"]["fill_rejected"], 1)

    def test_one_position_per_portfolio_and_no_reuse(self):
        import random
        rng = random.Random(3); p = 100.0; bars = []
        for i in range(3000):
            o = p; p = max(50, p * (1 + rng.gauss(0, 0.003))); h = max(o, p) * 1.001; l = min(o, p) * 0.999
            bars.append(Bar(at(i), D(f"{o:.4f}"), D(f"{h:.4f}"), D(f"{l:.4f}"), D(f"{p:.4f}")))
        pocs = [Poc(b.minute, b.c * D(rng.choice([1, -1]) * 0.002 + 1), D(rng.choice([5, -5]))) for b in bars[::3]]
        r = simulate(bars, pocs)
        self.assertGreater(len(r["trades"]), 20)
        for spec in ee.PORTFOLIOS:
            ts = sorted(only(r, spec.name), key=lambda t: t["opened"])
            for a, b in zip(ts, ts[1:]):
                self.assertLessEqual(a["closed"], b["opened"], spec.name)
            self.assertEqual(len({t["poc_minute"] for t in ts}), len(ts))
        h = only(r, "H")
        self.assertTrue(all(t["closed"] - t["opened"] <= 240 * MINUTE for t in h if not t["censored"]))
        for t in only(r, "C"):
            dist = abs(t["stop"] / t["entry"] - 1)
            self.assertTrue(D("0.005") - D("1e-20") <= dist <= D("0.05") + D("1e-20"))

    def test_funding_guard_and_entry_block(self):
        settle = (T0 // (8 * 3600000) + 1) * 8 * 3600000
        n = (settle - T0) // MINUTE
        bars = flat(n + 5)
        r = simulate(bars, [Poc(at(0), D(102), D(5))], A)
        (t,) = only(r)
        self.assertEqual((t["reason"], t["closed"]), ("FUNDING_GUARD", settle - MINUTE))
        # A POC created just before settlement cannot be entered within 3 minutes of it.
        bars = flat(n + 5)
        r = simulate(bars, [Poc(settle - 4 * MINUTE, D(102), D(5))], A)
        self.assertTrue(all(t["opened"] >= settle for t in only(r)))     # only after the settlement
        self.assertGreater(r["events"]["A"]["blocked_funding"], 0)
        # Without the guard the position is held and funding is charged.
        nog = simulate(bars + [bar(n + 5, 100, "102.5", 100, 102)], [Poc(at(0), D(102), D(5))], A,
                       Costs(funding_guard=False, funding_rate=D("0.001")))
        (t,) = only(nog)
        self.assertEqual(t["reason"], "TARGET"); self.assertEqual(t["funding"], D("0.1"))
        self.assertLess(t["gain"], candidate(D(100), D(102), Policy())["potential"])

    def test_delta_and_trend_filters(self):
        bars = flat(60) + [bar(60, 100, "102.5", "99.9", 102)]
        pocs = [Poc(at(55), D(102), D(-5))]                 # sells dominated: E rejects a long to it
        r = simulate(bars, pocs, (ee.PORTFOLIOS[4],))
        self.assertEqual(only(r, "E"), [])
        rising = [bar(i, 90 + i * D("0.1"), 90 + i * D("0.1") + D("0.05"), 90 + i * D("0.1") - D("0.05"), 90 + i * D("0.1")) for i in range(60)]
        f = (ee.PORTFOLIOS[5],)
        self.assertEqual(only(simulate(rising, [Poc(at(55), D(90), D(-5))], f), "F"), [])   # short against trend
        self.assertEqual(len(only(simulate(rising, [Poc(at(55), D(99), D(5))], f), "F")), 1)

class StatsTests(unittest.TestCase):
    def test_kaplan_meier_textbook(self):
        km = kaplan_meier([1, 2, 2, 3, 4], [True, True, False, True, False], (1, 2, 3, 10))
        self.assertEqual(km["survival"], {"1": 0.8, "2": 0.6, "3": 0.3, "10": 0.3})
        self.assertEqual(km["median_ms"], 3)

    def test_bootstrap_and_summary(self):
        g = [D("0.02"), D("-0.03"), D("0.015"), D("0.012"), D("-0.031"), D("0.02")]
        self.assertEqual(bootstrap_ci(g, seed=5), bootstrap_ci(g, seed=5))
        lo, hi = bootstrap_ci(g); mean = float(sum(g) / len(g))
        self.assertTrue(lo <= mean <= hi)
        trades = [dict(portfolio="A", gain=x, censored=False, opened=i, closed=i + 1, reason="T") for i, x in enumerate(g)]
        trades.append(dict(portfolio="A", gain=None, censored=True, opened=9, closed=10, reason="CENSORED_GAP", stop_gain=D("-0.031")))
        s = summarize(trades)
        self.assertAlmostEqual(s["expectancy"], mean)
        self.assertLess(s["worst_case_expectancy"], s["expectancy"])
        self.assertAlmostEqual(s["max_drawdown"], 3.4)      # peak +2 USDT to -1.4 USDT
        self.assertAlmostEqual(s["profit_factor"], 0.067 / 0.061, places=6)

    def test_walk_forward_uses_only_past(self):
        def t(name, opened, gain): return dict(portfolio=name, opened=opened, gain=D(gain), censored=False)
        trades = [t("A", i, "0.01") for i in range(10)] + [t("B", i, "-0.01") for i in range(10)]
        trades += [t("A", 10 + i, "-0.02") for i in range(10)] + [t("B", 10 + i, "0.03") for i in range(10)]
        wf = walk_forward(trades, 0, 20, folds=2)
        self.assertEqual(wf["folds"][1]["selected"], "A")          # best on fold 0, despite fold 1
        self.assertAlmostEqual(wf["oos_selected_expectancy"], -0.02)
        with self.assertRaises(ValueError): walk_forward(trades, 5, 5)

    def test_walk_forward_excludes_unresolved_training_trade(self):
        def t(n,o,c,g):return dict(portfolio=n,opened=o,closed=c,gain=D(g),censored=False)
        rows=[t("A",1,15,".5"),t("A",2,3,"-.01"),t("B",1,2,".01"),t("B",12,13,".02")]
        r=walk_forward(rows,0,20,folds=2,min_trades=1)
        self.assertEqual(r["folds"][1]["selected"],"B")
    def test_costs_monotone(self):
        bars = flat(5) + [bar(5, 100, "102.5", "99.9", 102)] + flat(3, 6, 102)
        pocs = [Poc(at(0), D(102), D(5))]
        s = ee.sensitivity(bars, pocs, A, fee_mult=(D(0), D(1), D(2)), slip_mult=(D(1),), funding_rates=())
        es = [row["A"] for row in s["costs"]]
        self.assertEqual(es, sorted(es, reverse=True))

@unittest.skipUnless(os.getenv("NOT_TEST_DSN"), "requires disposable PostgreSQL NOT_TEST_DSN")
class ReportDBTests(unittest.TestCase):
    def test_read_only_report(self):
        import psycopg
        from psycopg.rows import dict_row
        import research_report as rr
        c = psycopg.connect(os.environ["NOT_TEST_DSN"], autocommit=True, row_factory=dict_row)
        try:
            c.execute("DROP SCHEMA IF EXISTS not_research_test CASCADE; CREATE SCHEMA not_research_test; SET search_path=not_research_test")
            c.execute(Path("schema.sql").read_text())
            end = T0 + 200 * MINUTE
            for b in flat(5) + [bar(5, 100, "102.5", "99.9", 102)] + flat(190, 6, 102):
                c.execute("INSERT INTO candles VALUES ('1',%s,%s,%s,%s,%s,1)", (b.minute, b.o, b.h, b.l, b.c))
            c.execute("INSERT INTO poc_research(minute,target,reference_close,signed_delta,volume,features,first_touch_ms) VALUES "
                      "(%s,102,100,5,10,'{}',%s),(%s,90,102,-5,10,'{}',NULL)", (at(0), at(5), at(10)))
            c.execute("INSERT INTO poc_research(minute,target,reference_close,signed_delta,volume,features,data_quality) VALUES "
                      "(%s,95,100,5,10,'{}','SOURCE_REVISED')", (at(1),))
            r = rr.build(c, days=200 * MINUTE / DAY, end=end, folds=2)
            self.assertEqual(r["pocs"], 2)                          # the revised POC is excluded
            self.assertEqual(r["portfolios"]["A"]["trades"], 1)
            self.assertEqual(r["survival"]["all"]["events"], 1)
            self.assertIn("sensitivity", r)
            text = rr.telegram_text(r)
            self.assertLess(len(text), 3800); self.assertIn("A: n=1", text)
            self.assertEqual(c.execute("SELECT count(*) n FROM trades").fetchone()["n"], 0)   # nothing written
        finally:
            c.execute("DROP SCHEMA IF EXISTS not_research_test CASCADE"); c.close()

if __name__ == "__main__":
    unittest.main()
