import unittest
from decimal import Decimal as D
from not_core import *
class CoreTests(unittest.TestCase):
    def test_pocs_differ(self):
        r=cluster([("1","10","Buy"),("1","9","Sell"),("2","7","Sell")])
        self.assertEqual(r["volume_poc"],D(1))
        self.assertEqual(r["delta_poc"],D(2))
        self.assertEqual(r["delta_at_poc"],D(-7))
    def test_tie(self):
        self.assertEqual(cluster([("2","1","Buy"),("1","1","Buy")])["delta_poc"],D(1))
    def test_screen_rejected(self):
        self.assertIsNone(candidate(D(".0003420"),D(".0003386")))
    def test_long_short_and_net(self):
        for target in (D(98),D(102)):
            p=Policy();t=candidate(D(100),target,p)
            self.assertIsNotNone(t)
            self.assertGreaterEqual(t["potential"],D(".01"))
            self.assertEqual(exit_trade(t,target,p)["gain"],t["potential"])
            self.assertIsNone(exit_trade(t,D(100),p))
            self.assertLess(exit_trade(t,t["stop"],p)["gain"],D("-.03"))
            self.assertEqual(exit_trade(t,D(100),p,True)["reason"],"OUTAGE_STOP")
    def test_gap_cross(self):
        self.assertTrue(crossed(D(9),D(11),D(10)))
        self.assertTrue(crossed(D(11),D(10),D(10)))
    def test_levels(self):
        self.assertEqual(untouched_extrema([(1,D(12),D(5)),(2,D(10),D(6)),(3,D(11),D(7))]),[(3,"HIGH",D(11)),(3,"LOW",D(7)),(2,"LOW",D(6)),(1,"HIGH",D(12)),(1,"LOW",D(5))])
    def test_levels_accept_generator(self):
        rows=[(1,D(12),D(5)),(2,D(10),D(6))]
        self.assertEqual(untouched_extrema(r for r in rows),untouched_extrema(rows))
    def test_ma(self):
        self.assertEqual(indicators([1,2,3,4],(3,))[3],(D(3),D(3)))
    def test_bad_trade(self):
        with self.assertRaises(ValueError):cluster([("1","1","X")])
    def test_bounds(self):
        p=Policy()
        lo,hi=target_bounds(D(100),p)
        self.assertIsNone(candidate(D(100),lo+D(".00001"),p))
        self.assertIsNotNone(candidate(D(100),lo-D(".00001"),p))
        self.assertIsNone(candidate(D(100),hi-D(".00001"),p))
        self.assertIsNotNone(candidate(D(100),hi+D(".00001"),p))
    def test_settle_outage(self):
        p=Policy()
        t=candidate(D(100),D(102),p)          # long, stop ~97.02
        t["funding_at"]=None
        m=MINUTE
        quiet=[(0,D(100),D(101),D(99),D(100)),(m,D(100),D(101.5),D(99.5),D(101))]
        self.assertIsNone(settle_outage(t,quiet,p,0))
        r=settle_outage(t,quiet+[(2*m,D(101),D(102.5),D(100),D(102))],p,0)
        self.assertEqual((r["reason"],r["ts"]),("TARGET",2*m))
        self.assertEqual(r["gain"],t["potential"])
        # A candle spanning both levels is resolved against the position.
        r=settle_outage(t,[(0,D(100),D(103),D(96),D(100))],p,0)
        self.assertEqual(r["reason"],"STOP")
        self.assertEqual(r["exit"],execution(t["stop"],1,p,False))
        # A gap open below the stop fills at the observed open, not at the stop.
        r=settle_outage(t,quiet+[(2*m,D(90),D(91),D(89),D(90))],p,0)
        self.assertEqual((r["reason"],r["exit"]),("STOP",execution(D(90),1,p,False)))
        # Funding guard exits at the open of the minute before settlement.
        t["funding_at"]=3*m
        r=settle_outage(t,quiet+[(2*m,D(100.5),D(101),D(100),D(100)),(3*m,D(100),D(100),D(100),D(100))],p,0)
        self.assertEqual((r["reason"],r["ts"],r["exit"]),("FUNDING_GUARD",2*m,execution(D(100.5),1,p,False)))
        # The close time is never before the unmonitored interval began.
        t["funding_at"]=None
        self.assertEqual(settle_outage(t,[(0,D(100),D(100),D(96),D(97))],p,30000)["ts"],30000)
    def test_short_settle(self):
        p=Policy();t=candidate(D(100),D(98),p);t["funding_at"]=None
        self.assertEqual(settle_outage(t,[(0,D(100),D(100.5),D(97.9),D(98))],p,0)["reason"],"TARGET")
        self.assertEqual(settle_outage(t,[(0,D(100),D(104),D(97.9),D(98))],p,0)["reason"],"STOP")
    def test_partial_outage_boundary_is_uncertain(self):
        p=Policy();t=candidate(D(100),D(102),p)
        row=(0,D(100),D(103),D(99),D(100))
        result=replay_interval(t,[row],p,30000,60000)
        self.assertEqual(result["quality"],"BOUNDARY_AMBIGUOUS")
        self.assertEqual(result["reason"],"OUTAGE_AMBIGUOUS")
        self.assertLess(result["gain"],0)
        self.assertEqual(replay_interval(t,[row],p,0,60000)["quality"],"OHLC_REPLAY")
    def test_features(self):
        rows=[(D(1),D(10),"Buy"),(D(1),D(9),"Sell"),(D(2),D(7),"Sell")]
        r=cluster_features(cluster(rows),rows)
        self.assertEqual(D(r["vwap"]),D(33)/26)
        self.assertEqual(r["positive_poc"],"1")
        self.assertEqual(r["negative_poc"],"2")
        self.assertEqual(r["trade_count"],3)
    def test_zero_volume_guard_cannot_fill(self):
        p=Policy();t=candidate(D(100),D(102),p);t["funding_at"]=2*MINUTE
        rows=[(MINUTE,D(100),D(100),D(100),D(100),D(0)),(2*MINUTE,D(100),D(101),D(99),D(100),D(1))]
        result=replay_interval(t,rows,p,MINUTE,3*MINUTE)
        self.assertEqual((result["reason"],result["ts"]),("FUNDING_GUARD",2*MINUTE))
    def test_guard_open_precedes_intraminute_stop(self):
        p=Policy();t=candidate(D(100),D(102),p);t["funding_at"]=2*MINUTE
        r=replay_interval(t,[(MINUTE,D(100),D(104),D(95),D(100),D(1))],p,MINUTE,2*MINUTE)
        self.assertEqual((r["reason"],r["quality"]),("FUNDING_GUARD","OHLC_GUARD"))
if __name__=="__main__":unittest.main()
