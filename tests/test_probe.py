import unittest
from decimal import Decimal as D
from diagnostics.probe import summary
class ProbeTests(unittest.TestCase):
    def test_flag_variants_not_silently_accepted(self):
        rows=[{"p":D(1),"v":D(2),"BT":False,"RPI":False},{"p":D(2),"v":D(3),"BT":True,"RPI":False}]
        r=summary(rows,{"start":0,"volume":"2","low":"1","high":"1"})
        self.assertFalse(r["variants"]["all"]["match"])
        self.assertTrue(r["variants"]["no_block"]["match"])
    def test_zero_volume(self):
        self.assertTrue(summary([],{"start":0,"volume":"0","low":"1","high":"1"})["variants"]["all"]["match"])
