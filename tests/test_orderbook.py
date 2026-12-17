"""Order book tests. Frames are SYNTHETIC, shaped like Bybit V5 orderbook.50 messages."""
import os, time, unittest
from decimal import Decimal as D
from orderbook import OrderBook, OutOfSync, Stale, InsufficientDepth, fill_quote, fill_qty, round_trip

def snap(u=100, ts=1000, bids=(("0.0059", "1000"), ("0.0058", "2000")), asks=(("0.0060", "1000"), ("0.0061", "3000")), seq=10, cts=990):
    return {"topic": "orderbook.50.NOTUSDT", "type": "snapshot", "ts": ts, "cts": cts,
            "data": {"s": "NOTUSDT", "b": [list(x) for x in bids], "a": [list(x) for x in asks], "u": u, "seq": seq}}

def delta(u, ts, b=(), a=(), seq=None, cts=None):
    d = {"topic": "orderbook.50.NOTUSDT", "type": "delta", "ts": ts, "data": {"s": "NOTUSDT", "b": [list(x) for x in b], "a": [list(x) for x in a], "u": u}}
    if seq is not None: d["data"]["seq"] = seq
    if cts is not None: d["cts"] = cts
    return d

class BookTests(unittest.TestCase):
    def test_snapshot_delta_and_metrics(self):
        ob = OrderBook()
        self.assertEqual(ob.apply(snap(), received_ms=1030), 30)
        ob.apply(delta(101, 1100, b=[("0.0059", "0"), ("0.00595", "500")], a=[("0.0060", "400")], seq=11, cts=1095))
        self.assertEqual(ob.best_bid(), (D("0.00595"), D(500)))
        self.assertEqual(ob.best_ask(), (D("0.0060"), D(400)))
        self.assertNotIn(D("0.0059"), ob.bids)
        self.assertEqual(ob.mid(), D("0.005975"))
        self.assertAlmostEqual(float(ob.spread_bps()), 83.682, places=2)   # 0.00005 / 0.005975
        self.assertEqual(ob.imbalance(1), (D(500) - D(400)) / D(900))

    def test_sequence_rules(self):
        ob = OrderBook()
        with self.assertRaises(OutOfSync): ob.apply(delta(5, 1))            # delta before snapshot
        ob.apply(snap())
        with self.assertRaises(OutOfSync): ob.apply(delta(100, 1100))       # u not increasing
        self.assertFalse(ob.synced)
        ob.apply(snap())
        with self.assertRaises(OutOfSync): ob.apply(delta(101, 1100, seq=9))  # seq decreased
        self.assertFalse(ob.synced)
        ob.apply(snap())
        with self.assertRaises(OutOfSync): ob.apply(delta(101, 1100, cts=980))
        self.assertFalse(ob.synced)
        ob.apply(snap())
        ob.apply(delta(105, 1100))                                           # gap allowed by default
        strict = OrderBook(strict_u=True); strict.apply(snap())
        with self.assertRaises(OutOfSync): strict.apply(delta(102, 1100))
        # u == 1 means the exchange restarted the stream: reset, not an error.
        ob.apply(delta(1, 1200, b=[("0.0050", "1")], a=[("0.0051", "1")]))
        self.assertEqual(list(ob.bids), [D("0.0050")])

    def test_rejects_corrupt_and_crossed(self):
        for bad in (snap(bids=(("abc", "1"),)), snap(bids=(("0.0059", "-1"),)), snap(bids=(("NaN", "1"),)),
                    snap(bids=(("0", "1"),)), {"type": "snapshot", "ts": 1, "data": {"s": "BTCUSDT", "u": 1}},
                    {"type": "other", "data": {}}, {"type": "snapshot", "data": {"u": 1}}):
            with self.assertRaises(OutOfSync): OrderBook().apply(bad)
        ob = OrderBook(); ob.apply(snap())
        with self.assertRaises(OutOfSync): ob.apply(delta(101, 1100, b=[("0.0060", "1")]))   # locked
        self.assertFalse(ob.synced)
        with self.assertRaises(OutOfSync): ob.check(1100)

    def test_freshness_and_depth_cap(self):
        ob = OrderBook(depth=3)
        ob.apply(snap(bids=[(f"0.00{50+i}", "1") for i in range(5)], asks=[(f"0.00{60+i}", "1") for i in range(5)]))
        self.assertEqual(sorted(ob.bids), [D("0.0052"), D("0.0053"), D("0.0054")])
        self.assertEqual(sorted(ob.asks), [D("0.0060"), D("0.0061"), D("0.0062")])
        self.assertEqual(ob.check(now_ms=1500, max_age_ms=1000), 500)
        with self.assertRaises(Stale): ob.check(now_ms=2500, max_age_ms=1000)

class ExecutionTests(unittest.TestCase):
    def book(self):
        ob = OrderBook(); ob.apply(snap()); return ob

    def test_buy_walks_asks(self):
        # 1000 @ 0.0060 = 6 USDT, then 0.0061 for the rest of 10 USDT.
        r = fill_quote(self.book(), "Buy", "10", now_ms=1000)
        self.assertEqual(r["levels"], 2)
        self.assertEqual(r["quote"], D(10))
        self.assertEqual(r["qty"], D(1000) + D(4) / D("0.0061"))
        self.assertEqual(r["worst"], D("0.0061"))
        self.assertGreater(r["slippage_vs_best"], 0)
        self.assertEqual(r["fee"], D(10) * D("0.00055"))

    def test_qty_step_rounds_down_never_overfills(self):
        r = fill_quote(self.book(), "Buy", "10", qty_step=D(10), now_ms=1000)
        self.assertEqual(r["qty"] % 10, 0)
        self.assertLessEqual(r["quote"], D(10))
        self.assertGreater(r["quote"], D(10) - D("0.0061") * 10)

    def test_partial_fills_rejected(self):
        with self.assertRaises(InsufficientDepth): fill_quote(self.book(), "Buy", "1000", now_ms=1000)   # 24.3 USDT visible
        with self.assertRaises(InsufficientDepth): fill_qty(self.book(), "Sell", "3001", now_ms=1000)
        with self.assertRaises(InsufficientDepth): fill_quote(self.book(), "Buy", "0.001", qty_step=D(1000), now_ms=1000)
        with self.assertRaises(Stale): fill_quote(self.book(), "Buy", "1", now_ms=5000)

    def test_round_trip_costs(self):
        ob = self.book()
        r = round_trip(ob, ob, 1, "5", now_in=1000, now_out=1000)
        # Buy at ask 0.0060, sell same qty at bid 0.0059: spread + two fees.
        self.assertEqual(r["entry"]["vwap"], D("0.0060")); self.assertAlmostEqual(r["exit"]["vwap"], D("0.0059"), places=20)
        self.assertAlmostEqual(float(r["net_return"]), -(1 / 60) - 0.00055 - 0.00055 * 0.0059 / 0.0060, places=9)
        s = round_trip(ob, ob, -1, "5", now_in=1000, now_out=1000)
        self.assertLess(s["net_return"], 0)

class Benchmark(unittest.TestCase):
    @unittest.skipUnless(os.getenv("NOT_BENCH"), "set NOT_BENCH=1 to print throughput")
    def test_throughput(self):
        ob = OrderBook(); ob.apply(snap(bids=[(f"{0.0059 - i*1e-7:.7f}", "1000") for i in range(50)],
                                         asks=[(f"{0.0060 + i*1e-7:.7f}", "1000") for i in range(50)]))
        n = 20000; t = time.perf_counter()
        for i in range(n):
            ob.apply(delta(101 + i, 1000, b=[(f"{0.0059 - (i % 50)*1e-7:.7f}", str(1000 + i % 7))],
                           a=[(f"{0.0060 + (i % 50)*1e-7:.7f}", str(1000 + i % 5))]))
        dt = time.perf_counter() - t
        t2 = time.perf_counter()
        for _ in range(2000): fill_quote(ob, "Buy", "100", now_ms=1000)
        dt2 = time.perf_counter() - t2
        print(f"\napply: {n/dt:,.0f} deltas/s  fill_quote(100 USDT, L50): {2000/dt2:,.0f}/s")

if __name__ == "__main__":
    unittest.main()
