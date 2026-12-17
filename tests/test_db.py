import os,unittest
import psycopg
from pathlib import Path
from psycopg.errors import UniqueViolation
@unittest.skipUnless(os.getenv("NOT_TEST_DSN"),"requires disposable PostgreSQL NOT_TEST_DSN")
class DBTests(unittest.TestCase):
    def setUp(self):
        self.c=psycopg.connect(os.environ["NOT_TEST_DSN"],autocommit=True)
        self.c.execute("CREATE SCHEMA IF NOT EXISTS not_test")
        self.c.execute("SET search_path=not_test")
        self.c.execute(Path("schema.sql").read_text())
        self.c.execute("TRUNCATE trades,profiles,ticks RESTART IDENTITY CASCADE")
    def tearDown(self):
        self.c.execute("DROP SCHEMA not_test CASCADE");self.c.close()
    def test_dedup_and_single_position(self):
        self.c.execute("INSERT INTO ticks VALUES ('x',1,1,1,'Buy')")
        self.c.execute("INSERT INTO ticks VALUES ('x',1,1,1,'Buy') ON CONFLICT DO NOTHING")
        self.assertEqual(self.c.execute("SELECT count(*) FROM ticks").fetchone()[0],1)
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (1,1,1,1,1,0,'OPEN'),(2,1,1,1,1,0,'OPEN')")
        sql="INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip) VALUES (%s,1,1,1,2,.97,.99,100,.00055,.0002)"
        self.c.execute(sql,(1,))
        with self.assertRaises(UniqueViolation):self.c.execute(sql,(2,))
        self.c.execute("UPDATE trades SET closed_ms=2")
        self.c.execute(sql,(2,))

    def test_gap_reconciliation(self):
        from not_service import reconcile_profiles
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state,suspended_ms) VALUES (0,10,10,1,1,0,'SUSPENDED',60000),(1,20,20,1,1,0,'SUSPENDED',60000)")
        self.c.execute("INSERT INTO candles VALUES ('1',60000,10,11,9,10,1),('1',120000,10,11,9,10,1)")
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        reconcile_profiles(self.c,120000)
        rows=self.c.execute("SELECT state FROM profiles ORDER BY minute").fetchall()
        self.assertEqual([x["state"] for x in rows],["TOUCHED","OPEN"])

    def test_full_warmup_and_trade(self):
        from unittest.mock import patch
        from psycopg.rows import dict_row
        from not_service import Engine, gap
        from not_core import Policy,MINUTE
        self.c.row_factory=dict_row
        start=1800000
        clock=[start-MINUTE]
        with patch("not_service.now",side_effect=lambda:clock[0]):
            engine=Engine(self.c,Policy())
            engine.next_funding=start+100*MINUTE
            def tick(ts,price,qty,ident):
                clock[0]=ts
                engine.tick({"i":str(ident),"T":ts,"p":str(price),"v":str(qty),"S":"Buy"})
            for i in range(10):
                m=start+i*MINUTE
                tick(m+5000,98,10,2*i)
                tick(m+59000,100,1,2*i+1)
                clock[0]=m+MINUTE
                engine.confirm("1",{"start":m,"confirm":True,"open":"98","high":"100","low":"98","close":"100","volume":"11"})
                clock[0]+=4000
                engine.finalize()
                self.assertEqual(self.c.execute("SELECT count(*) n FROM trades").fetchone()["n"],0)
            self.assertEqual(len(engine.good),10)
            tick(start+10*MINUTE+5000,100,1,"entry")
            trade=self.c.execute("SELECT * FROM trades WHERE closed_ms IS NULL").fetchone()
            self.assertIsNotNone(trade)
            self.assertEqual(trade["direction"],-1)
            tick(start+10*MINUTE+6000,100,1,"same")
            self.assertEqual(self.c.execute("SELECT count(*) n FROM trades").fetchone()["n"],1)
            tick(start+10*MINUTE+7000,98,1,"target")
            self.assertEqual(self.c.execute("SELECT reason FROM trades").fetchone()["reason"],"TARGET")
            self.assertGreaterEqual(self.c.execute("SELECT gain FROM trades").fetchone()["gain"],Policy().minimum)
    def test_outage_position_stop(self):
        from psycopg.rows import dict_row
        from not_service import gap
        from not_core import Policy
        self.c.row_factory=dict_row
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,102,102,1,1,0,'USED')")
        self.c.execute("INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip) VALUES (0,1,1,100,102,97,.018,100,.00055,.0002)")
        gap(self.c,"simulated outage",Policy())
        r=self.c.execute("SELECT reason,gain,closed_ms FROM trades").fetchone()
        self.assertEqual(r["reason"],"OUTAGE_STOP")
        self.assertLess(r["gain"],0)
        self.assertIsNotNone(r["closed_ms"])

    def test_stats(self):
        from psycopg.rows import dict_row
        from telegram_ui import stats
        self.c.row_factory=dict_row
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,102,102,1,1,0,'USED')")
        self.c.execute("INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip,closed_ms,exit,reason,gain) VALUES (0,1,1,100,102,97,.018,100,.00055,.0002,60001,102,'TARGET',.018889)")
        self.assertIn("Чистый PnL: 1.8889 USDT",stats(self.c))
        self.assertIn("Сделок: 0",stats(self.c,70000))
