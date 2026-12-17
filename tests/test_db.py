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
    def open_trade(self,**extra):
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,102,102,1,1,0,'USED')")
        cols=dict(source_minute=0,opened_ms=1000,direction=1,entry=100,target=102,stop=97,potential=.018,notional=100,fee=.00055,slip=.0002,funding_at=10**12)
        cols.update(extra)
        self.c.execute("INSERT INTO trades(%s) VALUES (%s)"%(",".join(cols),",".join(["%s"]*len(cols))),list(cols.values()))
    def engine(self,clock,klines=None):
        from not_service import Engine
        from not_core import Policy
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        e=Engine(self.c,Policy(),klines=klines);e.next_funding=None
        return e
    def test_outage_marks_position_unmonitored(self):
        from not_service import gap
        self.open_trade()
        self.c.execute("INSERT INTO ticks VALUES ('a',5000,100,1,'Buy')")
        gap(self.c,"simulated outage")
        gap(self.c,"second outage")
        r=self.c.execute("SELECT closed_ms,unmonitored_ms FROM trades").fetchone()
        self.assertIsNone(r["closed_ms"])
        self.assertEqual(r["unmonitored_ms"],5000)   # earliest unobserved moment is kept
    def replay(self,rows,funding_at=10**12,until=None):
        from unittest.mock import patch
        from not_service import gap
        from not_core import MINUTE
        self.open_trade(funding_at=funding_at)
        self.c.execute("INSERT INTO ticks VALUES ('a',5000,100,1,'Buy')")
        gap(self.c,"outage")
        ts=until or 5*MINUTE+1000
        calls=[]
        def klines(a,b):
            calls.append((a,b));return rows
        with patch("not_service.now",return_value=ts):
            e=self.engine(None,klines)
            e.tick({"i":"b","T":ts,"p":"100","v":"1","S":"Buy"})
        return self.c.execute("SELECT * FROM trades").fetchone(),calls
    def candles(self,lows,highs=None):
        from decimal import Decimal as D
        from not_core import MINUTE
        return [[i*MINUTE,D(100),D(highs[i] if highs else 101),D(l),D(100),D(1)] for i,l in enumerate(lows)]
    def test_replay_survives(self):
        r,calls=self.replay(self.candles([99,99,98,99,99,99]))
        self.assertEqual(calls,[(0,5*60000+1000)])
        self.assertIsNone(r["closed_ms"]);self.assertIsNone(r["unmonitored_ms"])
    def test_replay_stop_during_outage(self):
        r,_=self.replay(self.candles([99,99,96,99,99,99]))
        self.assertEqual((r["reason"],r["closed_ms"]),("STOP",2*60000))
        self.assertIsNone(r["unmonitored_ms"])
    def test_replay_target_during_outage(self):
        r,_=self.replay(self.candles([99]*6,[101,101,101,102,101,101]))
        self.assertEqual((r["reason"],r["closed_ms"]),("TARGET",3*60000))
        self.assertGreater(r["gain"],0)
    def test_replay_missing_exchange_data(self):
        rows=self.candles([99]*6);del rows[2]
        r,_=self.replay(rows)
        self.assertEqual(r["reason"],"OUTAGE_STOP")
    def test_replay_failure_keeps_position(self):
        from not_core import MINUTE
        def boom(a,b):raise ConnectionError("no route")
        from unittest.mock import patch
        from not_service import gap
        self.open_trade();self.c.execute("INSERT INTO ticks VALUES ('a',5000,100,1,'Buy')");gap(self.c,"outage")
        with patch("not_service.now",return_value=MINUTE*3):
            e=self.engine(None,boom)
            with self.assertRaises(ConnectionError):
                with self.c.transaction():e.tick({"i":"b","T":MINUTE*3,"p":"100","v":"1","S":"Buy"})
        r=self.c.execute("SELECT closed_ms,unmonitored_ms FROM trades").fetchone()
        self.assertIsNone(r["closed_ms"]);self.assertEqual(r["unmonitored_ms"],5000)
    def test_funding_missed_charges_funding(self):
        from unittest.mock import patch
        from decimal import Decimal as D
        self.open_trade(funding_at=60000)
        with patch("not_service.now",return_value=61000):
            e=self.engine(None);e.funding_rate=D("0.001")
            e.tick({"i":"f","T":61000,"p":"100","v":"1","S":"Buy"})
        r=self.c.execute("SELECT * FROM trades").fetchone()
        self.assertEqual(r["reason"],"FUNDING_GUARD")
        self.assertEqual(r["funding"],D("0.1"))   # long pays rate*price
        self.assertLess(r["gain"],D("-0.001"))
    def test_funding_guard_before_settlement(self):
        from unittest.mock import patch
        self.open_trade(funding_at=120000)
        with patch("not_service.now",return_value=61000):
            self.engine(None).tick({"i":"g","T":61000,"p":"100.5","v":"1","S":"Buy"})
        r=self.c.execute("SELECT * FROM trades").fetchone()
        self.assertEqual((r["reason"],r["funding"]),("FUNDING_GUARD",0))
    def test_late_tick_keeps_used_profile(self):
        from unittest.mock import patch
        self.open_trade(funding_at=10**9)
        with patch("not_service.now",return_value=70000):
            e=self.engine(None)
            e.tick({"i":"x1","T":65000,"p":"100","v":"1","S":"Buy"})
            e.tick({"i":"x2","T":100,"p":"100","v":"1","S":"Buy"})
        self.assertTrue(e.requires_reconnect)
        self.assertEqual(self.c.execute("SELECT state FROM profiles WHERE minute=0").fetchone()["state"],"USED")
    def test_malformed_and_implausible_data(self):
        from unittest.mock import patch
        with patch("not_service.now",return_value=70000):
            e=self.engine(None)
            for bad in ({"i":"m","T":70000,"p":"NaN","v":"1","S":"Buy"},{"i":"m","T":70000,"p":"1","v":"Infinity","S":"Buy"},
                        {"i":"m","T":70000,"p":"1","v":"1","S":"?"},{"T":70000,"p":"1","v":"1","S":"Buy"},{"i":"m","T":"x","p":"1","v":"1","S":"Buy"}):
                with self.assertRaises(ValueError):
                    with self.c.transaction():e.tick(bad)
            e.tick({"i":"j1","T":70000,"p":"1","v":"1","S":"Buy"})
            self.assertFalse(e.requires_reconnect)
            e.tick({"i":"j2","T":70001,"p":"1.5","v":"1","S":"Buy"})
            self.assertTrue(e.requires_reconnect)
            with self.assertRaises(ValueError):
                e.confirm("1",{"start":60000,"confirm":True,"open":"1","high":"0.9","low":"0.8","close":"1","volume":"1"})
            e.ticker({"nextFundingTime":"garbage","fundingRate":"0.9"})
            self.assertIsNone(e.funding_rate)
            e.ticker({"nextFundingTime":str(70000+3600000),"fundingRate":"0.0001"})
            self.assertEqual(e.next_funding,70000+3600000)
    def test_zero_volume_minute_is_contiguous(self):
        from unittest.mock import patch
        from not_core import MINUTE
        clock=[10*MINUTE]
        with patch("not_service.now",side_effect=lambda:clock[0]):
            e=self.engine(None)
            for i,(vol,trades) in enumerate(((1,[("q1","1")]),(0,[]),(1,[("q2","1")]))):
                m=(11+i)*MINUTE
                for ident,p in trades:
                    clock[0]=m+1000;e.tick({"i":ident,"T":m+1000,"p":p,"v":"1","S":"Buy"})
                clock[0]=m+MINUTE
                e.confirm("1",{"start":m,"confirm":True,"open":"1","high":"1","low":"1","close":"1","volume":str(vol)})
                clock[0]+=4000;e.finalize()
        self.assertFalse(e.requires_reconnect)
        self.assertEqual(list(e.good),[11*MINUTE,12*MINUTE,13*MINUTE])
    def test_refresh_levels_and_crosses(self):
        from psycopg.rows import dict_row
        from not_service import refresh
        self.c.row_factory=dict_row
        h=3600000
        # Hourly highs 5,9,7,6 then a lower bar; 1m candles after the last hour reach 8.
        for i,(hi,lo) in enumerate(((5,1),(9,2),(7,3),(6,4),(5.5,4.5))):
            self.c.execute("INSERT INTO candles VALUES ('60',%s,%s,%s,%s,%s,1)",(i*h,lo,hi,lo,lo))
        self.c.execute("INSERT INTO candles VALUES ('1',%s,5,8,4.9,5,1)",(5*h,))
        refresh(self.c,"60")
        highs=sorted(float(r["price"]) for r in self.c.execute("SELECT price FROM levels WHERE tf='60' AND kind='HIGH'"))
        self.assertEqual(highs,[9.0])   # 7,6,5.5 lie inside the later range 4.5..8
        for i in range(30):
            self.c.execute("INSERT INTO candles VALUES ('5',%s,1,%s,1,%s,1)",(i*300000,200,100 if i<29 else 1))
        refresh(self.c,"5")
        self.c.execute("INSERT INTO candles VALUES ('5',%s,1,200,1,200,1)",(30*300000,))
        refresh(self.c,"5")
        data=self.c.execute("SELECT data FROM analytics WHERE tf='5'").fetchone()["data"]
        self.assertIn(["SMA","9","UP"],data["price_cross"])
    def test_volume_mismatch_invalidates(self):
        from unittest.mock import patch
        from not_core import MINUTE
        clock=[10*MINUTE]
        with patch("not_service.now",side_effect=lambda:clock[0]):
            e=self.engine(None);m=11*MINUTE
            clock[0]=m+1000;e.tick({"i":"v1","T":m+1000,"p":"1","v":"2","S":"Sell"})
            clock[0]=m+MINUTE
            e.confirm("1",{"start":m,"confirm":True,"open":"1","high":"1","low":"1","close":"1","volume":"3"})
            clock[0]+=4000;e.finalize()
        self.assertTrue(e.requires_reconnect)
        self.assertEqual(self.c.execute("SELECT reason FROM gaps").fetchone()["reason"],"minute volume or price range mismatch")
    def test_cleanup(self):
        from unittest.mock import patch
        from not_service import cleanup
        day=86400000;t=100*day
        self.open_trade()
        self.c.execute("UPDATE trades SET closed_ms=2,exit=97,reason='STOP',gain=-0.03")
        self.c.execute("INSERT INTO ticks SELECT 'old'||g,%s-2*day-g,1,1,'Buy' FROM generate_series(1,50) g".replace("%s-2*day",str(t-2*day)))
        self.c.execute("INSERT INTO ticks VALUES ('new',%s,1,1,'Buy')",(t-1000,))
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (60000,1,1,1,1,0,'TOUCHED'),(120000,1,1,1,1,0,'UNKNOWN'),(180000,1,1,1,1,0,'OPEN'),(240000,1,1,1,1,0,'SUSPENDED'),(%s,1,1,1,1,0,'TOUCHED')",(t-day,))
        self.c.execute("INSERT INTO clusters SELECT minute,1,1,0 FROM profiles")
        self.c.execute("INSERT INTO gaps(ts,reason) VALUES (1,'old'),(%s,'new')",(t,))
        with patch("not_service.now",return_value=t):
            removed=cleanup(self.c,{},batch=7)
        self.assertEqual({k:removed[k] for k in ("ticks","clusters","profiles","gaps")},{"ticks":50,"clusters":4,"profiles":2,"gaps":1})
        self.assertEqual(self.c.execute("SELECT count(*) n FROM ticks").fetchone()["n"],1)
        self.assertEqual([r["minute"] for r in self.c.execute("SELECT minute FROM profiles ORDER BY minute")],[0,180000,240000,t-day])
        self.assertEqual([r["minute"] for r in self.c.execute("SELECT minute FROM clusters ORDER BY minute")],[0,t-day])
        self.assertIn('"ticks": 50',self.c.execute("SELECT value FROM settings WHERE key='cleanup'").fetchone()["value"])

    def test_stats(self):
        from psycopg.rows import dict_row
        from telegram_ui import stats
        self.c.row_factory=dict_row
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,102,102,1,1,0,'USED')")
        self.c.execute("INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip,closed_ms,exit,reason,gain) VALUES (0,1,1,100,102,97,.018,100,.00055,.0002,60001,102,'TARGET',.018889)")
        self.assertIn("Чистый PnL: 1.8889 USDT",stats(self.c))
        self.assertIn("Сделок: 0",stats(self.c,70000))

    def test_invalid_tick_does_not_poison_checkpoint(self):
        from unittest.mock import patch
        with patch("not_service.now",return_value=70000):
            e=self.engine(None)
            e.tick({"i":"ok","T":70000,"p":"1","v":"1","S":"Buy","seq":10,"BT":False,"RPI":True})
            e.tick({"i":"bad","T":70001,"p":"1.5","v":"1","S":"Buy"})
        self.assertEqual(self.c.execute("SELECT count(*) n FROM ticks").fetchone()["n"],1)
        self.assertEqual(self.c.execute("SELECT ts FROM market_checkpoint").fetchone()["ts"],70000)
        self.assertEqual(self.c.execute("SELECT trade_id FROM rejected_ticks").fetchone()["trade_id"],"bad")
    def test_missing_current_candle_not_accepted(self):
        r,_=self.replay(self.candles([99]*5))
        self.assertEqual(r["exit_quality"],"SYNTHETIC_STOP")
    def test_boundary_target_not_verified(self):
        r,_=self.replay(self.candles([99]*6,[103,101,101,101,101,101]))
        self.assertEqual(r["exit_quality"],"BOUNDARY_AMBIGUOUS")

    def test_research_survives_profile_cleanup(self):
        from unittest.mock import patch
        from not_service import cleanup
        self.c.execute("INSERT INTO poc_research(minute,target,reference_close,signed_delta,volume,features,last_observed_ms) VALUES (0,1,2,1,1,'{}',60000)")
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,1,1,1,1,0,'UNKNOWN')")
        with patch("not_service.now",return_value=10*86400000):cleanup(self.c,{})
        self.assertEqual(self.c.execute("SELECT count(*) FROM profiles").fetchone()[0],0)
        self.assertEqual(self.c.execute("SELECT censor_reason FROM poc_research").fetchone()[0],"HORIZON")

    def test_historical_funding_used_not_next_ticker(self):
        from unittest.mock import patch
        from decimal import Decimal as D
        self.open_trade(funding_at=60000)
        with patch("not_service.now",return_value=61000):
            e=self.engine(None);e.funding_rate=D(".009")
            e.funding_lookup=lambda at:(D(".001"),D("101"))
            e.tick({"i":"f","T":61000,"p":"100","v":"1","S":"Buy"})
        r=self.c.execute("SELECT funding,funding_quality FROM trades").fetchone()
        self.assertEqual(r["funding"],D(".101"))
        self.assertEqual(r["funding_quality"],"HISTORICAL_RATE_MARK_PROXY")
        self.assertEqual(self.c.execute("SELECT settlement_ms FROM funding_audit").fetchone()["settlement_ms"],60000)

    def test_background_history_repair_only_fills_holes(self):
        import threading
        from unittest.mock import patch
        from psycopg.rows import dict_row
        from not_service import repair_history
        self.c.row_factory=dict_row
        self.c.execute("INSERT INTO candles VALUES ('1',0,1,1,1,1,1)")
        self.c.execute("INSERT INTO history_gaps VALUES ('1',0,120000,1,0)")
        rows=[["0","2","2","2","2","1"],["60000","3","3","3","3","1"]]
        with patch("not_service.now",return_value=180000),patch("not_service.rest",return_value={"list":rows}):
            self.assertEqual(repair_history(self.c,{},threading.Event()),1)
        self.assertEqual(self.c.execute("SELECT c FROM candles ORDER BY start_ms").fetchall(),[{"c":1},{"c":3}])
        self.assertEqual(self.c.execute("SELECT count(*) n FROM history_gaps").fetchone()["n"],0)

    def test_low_disk_blocks_new_entry_not_management(self):
        from unittest.mock import patch
        from collections import namedtuple
        from psycopg.rows import dict_row
        from not_service import system_health
        self.c.row_factory=dict_row
        usage=namedtuple("Usage","total used free")(10**10,10**10-1,1)
        with patch("not_service.shutil.disk_usage",return_value=usage):
            self.assertTrue(system_health(self.c,{})["local_disk_low"])
        self.assertEqual(self.c.execute("SELECT value FROM settings WHERE key='disk_guard'").fetchone()["value"],"true")

    def test_rollup_only_complete_minutes(self):
        from not_service import audit_rollup,candle
        from unittest.mock import patch
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        candle(self.c,"3",[0,10,14,9,13,6])
        candle(self.c,"1",[0,10,12,9,11,1])
        candle(self.c,"1",[60000,11,13,10,12,2])
        with patch("not_service.now",return_value=180000):
            self.assertEqual(audit_rollup(self.c,"3",0),"INCOMPLETE")
            candle(self.c,"1",[120000,12,14,11,13,3])
            self.assertEqual(audit_rollup(self.c,"3",0),"MATCH")
            candle(self.c,"3",[0,10,14,9,13,7])
            self.assertEqual(audit_rollup(self.c,"3",0),"MISMATCH")
    def test_duplicate_confirmation_and_higher_tf_no_profile(self):
        from unittest.mock import patch
        from not_core import MINUTE
        clock=12*MINUTE
        with patch("not_service.now",return_value=clock):
            e=self.engine(None);m=11*MINUTE
            k={"start":m,"confirm":True,"open":"1","high":"1","low":"1","close":"1","volume":"0"}
            e.confirm("1",k);first=e.pending[m][1]
            e.confirm("1",k);self.assertEqual(e.pending[m][1],first)
            e.confirm("3",dict(k,start=9*MINUTE))
            self.assertEqual(list(e.pending),[m])
            self.assertEqual(self.c.execute("SELECT count(*) n FROM profiles").fetchone()["n"],0)
            e.confirm("1",dict(k,volume="1"))
            self.assertTrue(e.requires_reconnect)
    def test_year_missing_month_not_aggregated(self):
        from not_service import annual,candle
        from datetime import datetime,timezone
        from unittest.mock import patch
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        ms=lambda y,m:int(datetime(y,m,1,tzinfo=timezone.utc).timestamp()*1000)
        for m in range(1,12):candle(self.c,"M",[ms(2025,m),1,2,1,2,1])
        with patch("not_service.now",return_value=ms(2026,1)):
            annual(self.c)
            self.assertEqual(self.c.execute("SELECT count(*) n FROM candles WHERE tf='Y'").fetchone()["n"],0)
            candle(self.c,"M",[ms(2025,12),2,3,1,2,1]);annual(self.c)
            self.assertEqual(self.c.execute("SELECT v FROM candles WHERE tf='Y'").fetchone()["v"],12)

    def test_persistent_report_snapshot_and_no_trade_mutation(self):
        from psycopg.rows import dict_row
        from report_store import persist,persist_research
        self.c.row_factory=dict_row
        cfg={"fee":".00055","slip":".0002"}
        self.assertTrue(persist(self.c,cfg,3600000))
        self.assertFalse(persist(self.c,cfg,3600000))
        self.assertTrue(persist_research(self.c,cfg,3600000))
        self.assertEqual(self.c.execute("SELECT count(*) n FROM report_snapshots").fetchone()["n"],2)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM trades").fetchone()["n"],0)

    def test_primary_long_stop_and_strict_source_after_reopen(self):
        from unittest.mock import patch
        from psycopg.rows import dict_row
        from not_service import Engine,setting
        from not_core import Policy,MINUTE
        from decimal import Decimal as D
        self.c.row_factory=dict_row
        start=60*MINUTE;clock=[start-MINUTE]
        with patch("not_service.now",side_effect=lambda:clock[0]):
            e=Engine(self.c,Policy());e.next_funding=start+100*MINUTE
            def tick(ts,p,q,i):
                clock[0]=ts;e.tick({"T":ts,"p":str(p),"v":str(q),"S":"Sell","i":str(i)})
            for i in range(10):
                m=start+i*MINUTE
                tick(m+1000,102,10,2*i);tick(m+59000,100,1,2*i+1)
                clock[0]=m+MINUTE
                e.confirm("1",dict(start=m,confirm=True,open="102",high="102",low="100",close="100",volume="11"))
                clock[0]+=4000;e.finalize()
            self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (%s,101.5,101.5,1,1,0,'OPEN')",(start-MINUTE,))
            ts=start+10*MINUTE+5000
            setting(self.c,"paused","true");tick(ts,100,1,"paused")
            self.assertEqual(self.c.execute("SELECT count(*) n FROM trades").fetchone()["n"],0)
            setting(self.c,"paused","false");tick(ts+1,100,1,"entry")
            t=self.c.execute("SELECT * FROM trades WHERE closed_ms IS NULL").fetchone()
            self.assertEqual(t["direction"],1);self.assertEqual(t["target"],102)
            self.assertEqual(t["context"]["signal_timeframe"],"1")
            setting(self.c,"paused","true");tick(ts+2,96,1,"stop")
            r=self.c.execute("SELECT * FROM trades").fetchone()
            self.assertEqual(r["reason"],"STOP")
            self.assertLess(r["gain"],D("-.03"))
            self.assertEqual(r["exit_quality"],"TICK_MODEL")
            self.assertEqual(self.c.execute("SELECT state FROM profiles WHERE minute=%s",(r["source_minute"],)).fetchone()["state"],"USED")

    def test_rest_revision_quarantines_previous_matched_poc(self):
        from psycopg.rows import dict_row
        from not_service import candle
        self.c.row_factory=dict_row
        candle(self.c,"1",[0,10,12,9,10,5])
        self.c.execute("INSERT INTO minute_quality(minute,status) VALUES (0,'MATCH')")
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,12,12,2,3,1,'OPEN')")
        candle(self.c,"1",[0,10,12,9,10,6])
        self.assertEqual(self.c.execute("SELECT status FROM minute_quality").fetchone()["status"],"CANDLE_REVISED")
        self.assertEqual(self.c.execute("SELECT state FROM profiles").fetchone()["state"],"UNKNOWN")

    def test_db_rejects_unqualified_primary_signal(self):
        from psycopg.errors import CheckViolation
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (0,102,102,1,1,0,'OPEN')")
        sql="""INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip,entry_quality)
               VALUES (0,60001,1,100,102,97,.018,100,.00055,.0002,'MATCH_AT_ENTRY')"""
        with self.assertRaises(CheckViolation):self.c.execute(sql)
        self.c.execute("INSERT INTO candles VALUES ('1',0,100,102,100,100,1)")
        self.c.execute("INSERT INTO minute_quality(minute,status) VALUES (0,'MATCH')")
        self.c.execute(sql)
        self.assertEqual(self.c.execute("SELECT count(*) FROM trades").fetchone()[0],1)
    def test_history_batch_upserts_and_detects_conflicting_duplicate(self):
        from not_service import store_window
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        rows=[[0,1,2,1,2,5],[60000,2,3,2,3,6],[60000,2,3,2,3,7]]
        self.assertEqual(store_window(self.c,"1",0,120000,rows),1)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM candles").fetchone()["n"],1)
        self.assertEqual(store_window(self.c,"1",0,120000,rows[:2]),0)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM candles").fetchone()["n"],2)
