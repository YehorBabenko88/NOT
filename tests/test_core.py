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
if __name__=="__main__":unittest.main()
