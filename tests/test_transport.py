import unittest
from unittest.mock import patch,MagicMock
from datetime import datetime,timezone
from not_service import boundary,next_boundary,rest
from telegram_ui import authorized
class TransportTests(unittest.TestCase):
    def test_utc_boundaries(self):
        t=int(datetime(2026,12,17,12,45,11,tzinfo=timezone.utc).timestamp()*1000)
        self.assertEqual(boundary("1",t)%60000,0)
        self.assertEqual(datetime.fromtimestamp(boundary("W",t)/1000,timezone.utc).weekday(),0)
        self.assertEqual(datetime.fromtimestamp(next_boundary("M",boundary("M",t))/1000,timezone.utc).year,2027)
    def test_rest_retry(self):
        import requests
        response=MagicMock()
        response.json.return_value={"retCode":0,"result":{"list":[]}}
        with patch("not_service.requests.get",side_effect=[requests.Timeout(),response]) as get,patch("not_service.time.sleep"):
            self.assertEqual(rest({"rest":"https://api.bybit.com"},"kline",interval="1"),{"list":[]})
            self.assertEqual(get.call_count,2)
            self.assertEqual(get.call_args.kwargs["params"]["symbol"],"NOTUSDT")
    def test_candle_validation(self):
        from not_service import ohlcv
        self.assertEqual(ohlcv(["60000","1","2","0.5","1.5","3"])[0],60000)
        for bad in (["0","1","2","3","1","1"],["0","1","2","0.5","1","-1"],["0","NaN","2","0.5","1","1"],["0","1"],["x","1","2","0.5","1","1"],["0","1","2","0","1","1"]):
            with self.assertRaises(ValueError):ohlcv(bad)
    def test_store_window_tracks_bad_rows_as_gaps(self):
        from not_service import store_window
        c=MagicMock()
        c.execute.return_value.fetchone.return_value=None
        c.execute.return_value.fetchall.return_value=[]
        rows=[["0","1","2","0.5","1","1"],["60000","1","0.1","0.5","1","1"],["120000","bad","2","0.5","1","1"],["999999","1","2","0.5","1","1"]]
        with patch("not_service.now",return_value=1):
            self.assertEqual(store_window(c,"1",0,180000,rows),2)
        inserts=[x for x in c.execute.call_args_list if x.args[0].startswith("INSERT INTO candles")]
        self.assertEqual(len(inserts),1)
    def test_minute_klines_paginates(self):
        from not_service import minute_klines
        seen=[]
        def fake(cfg,path,**p):
            seen.append((p["start"],p["end"]))
            return {"list":[[str(t),"1","1","1","1","1"] for t in range(p["start"],p["end"]+1,60000)][::-1]+[["bad"]]}
        with patch("not_service.rest",side_effect=fake):
            rows=minute_klines({},0,1500*60000)
        self.assertEqual(seen,[(0,1000*60000-1),(1000*60000,1500*60000)])
        self.assertEqual([r[0] for r in rows],list(range(0,1501*60000,60000)))
    def test_log_redaction(self):
        from not_service import safe
        cfg={"telegram_token":"123456:SECRETSECRET","dsn":"host=x password=hunter2hunter2"}
        self.assertNotIn("SECRET",safe(RuntimeError("https://api.telegram.org/bot123456:SECRETSECRET/x"),cfg))
        self.assertEqual(safe(RuntimeError("password authentication failed: hunter"),cfg),"RuntimeError")
    def test_rest_rejects_malformed_payload(self):
        response=MagicMock();response.json.return_value={"retCode":0,"result":None}
        with patch("not_service.requests.get",return_value=response) as get,patch("not_service.time.sleep"):
            with self.assertRaises(ValueError):rest({"rest":"x"},"kline")
            self.assertEqual(get.call_count,5)
    def test_telegram_allowlist(self):
        self.assertTrue(authorized({"chat":{"id":12,"type":"private"},"from":{"id":13}},12,13))
        self.assertFalse(authorized({"chat":{"id":12,"type":"group"},"from":{"id":13}},12,13))
        self.assertFalse(authorized({"chat":{"id":12,"type":"private"},"from":{"id":99}},12,13))
        self.assertFalse(authorized({},12,13))

    def test_socket_dispatch_and_recovery(self):
        import json,tempfile,threading,websocket,time
        from pathlib import Path
        from not_service import run
        stop=threading.Event()
        c=MagicMock()
        c.__enter__.return_value=c
        c.execute.return_value.fetchone.return_value={"ok":True}
        r1=MagicMock();r1.start.return_value=r1
        r1.get.side_effect=ConnectionError("test disconnect")
        r2=MagicMock();r2.start.return_value=r2
        r2.overflow=False;r2.error=None;r2.depth.return_value=0;r2.stats={}
        def receive(timeout=.25):
            return (time.monotonic(),{"topic":"publicTrade.NOTUSDT","data":[{"i":"trade","T":1,"p":"1","v":"1","S":"Buy"}]})
        r2.get.side_effect=receive
        eng=MagicMock();eng.requires_reconnect=False
        eng.tick.side_effect=lambda t:stop.set()
        with tempfile.TemporaryDirectory() as tmp:
            cfg=Path(tmp)/"config.json"
            cfg.write_text(json.dumps({"dsn":"test","fee":".00055","slip":".0002","notional":"100","ws":"wss://stream.bybit.com/v5/public/linear"}))
            with patch("not_service.CFG",cfg),patch("not_service.db",return_value=c),patch("not_service.backfill"),patch("not_service.refresh"),patch("not_service.gap") as gap,patch("not_service.system_health"),patch("not_service.start_janitor"),patch("not_service.start_reports"),patch("not_service.prepare_recovery"),patch("not_service.Engine",return_value=eng),patch("not_service.BoundedReceiver",side_effect=[r1,r2]) as connect:
                timer=threading.Timer(8,stop.set);timer.start()
                try:run(stop)
                finally:timer.cancel()
            self.assertEqual(connect.call_count,2)
            self.assertTrue(any(x.args[1]=="stream/database failure" for x in gap.call_args_list))
            eng.tick.assert_called_once()
            self.assertIn("publicTrade.NOTUSDT",connect.call_args_list[0].args[1])
            self.assertTrue(r1.close.called and r2.close.called)
    def test_telegram_pause_only_authorized(self):
        import threading
        from telegram_ui import loop
        stop=threading.Event()
        c=MagicMock()
        c.__enter__.return_value=c
        c.execute.return_value.fetchone.return_value=None
        def post(url,**kwargs):
            response=MagicMock()
            if url.endswith("getUpdates"):
                response.json.return_value={"ok":True,"result":[
                    {"update_id":1,"message":{"chat":{"id":12,"type":"private"},"from":{"id":99},"text":"/pause"}},
                    {"update_id":2,"message":{"chat":{"id":12,"type":"private"},"from":{"id":13},"text":"/pause"}}]}
            else:
                response.json.return_value={"ok":True,"result":{}}
                stop.set()
            return response
        with patch("telegram_ui.db",return_value=c),patch("telegram_ui.setting") as setting,patch("telegram_ui.requests.post",side_effect=post) as send:
            loop({"telegram_token":"fake","telegram_chat_id":"12","telegram_user_id":"13"},stop)
        self.assertEqual(send.call_count,2)
        self.assertEqual(sum(1 for x in setting.call_args_list if x.args[1:]==("paused","true")),1)

    def test_worker_cannot_mask_market_watchdog(self):
        import tempfile,threading,os
        from pathlib import Path
        from not_service import heartbeat
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ,{"NOT_STOP":str(Path(tmp)/"stop.flag")}):
            worker=threading.Thread(target=heartbeat)
            worker.start();worker.join()
            self.assertFalse((Path(tmp)/"heartbeat").exists())
            with patch("not_service._last_beat",0):heartbeat()
            self.assertTrue((Path(tmp)/"heartbeat").exists())

    def test_prefetch_skips_duplicate_first_recovery_tick(self):
        from not_service import prepare_recovery
        from decimal import Decimal as D
        import threading
        c=MagicMock()
        trade=dict(id=1,unmonitored_ms=1000,funding_at=9999999,entry=D(100),target=D(102),stop=D(97),direction=1,fee=D(".00055"),slip=D(".0002"))
        c.execute.side_effect=[MagicMock(fetchone=lambda:trade),iter([{"id":"seen"}])]
        e=MagicMock()
        msg={"topic":"publicTrade.NOTUSDT","data":[{"i":"seen","T":60001},{"i":"new","T":60002}]}
        rows=[[0,D(100),D(101),D(99),D(100),D(1)],[60000,D(100),D(101),D(99),D(100),D(1)]]
        with patch("not_service.now",return_value=60002),patch("not_service.await_rest",return_value=rows) as call:
            prepare_recovery(c,e,msg,{},MagicMock(),MagicMock(),threading.Event())
        self.assertEqual(call.call_args.args[-1],60002)
        self.assertEqual(e.klines(0,60002),rows)
