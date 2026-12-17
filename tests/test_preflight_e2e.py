"""Scripted market frames, real receiver/market loop/PostgreSQL and all Telegram commands.
No live Bybit or Telegram credentials. The virtual clock removes the ten-minute wait."""
import json,os,tempfile,threading,time,unittest
from collections import deque
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch,MagicMock
from decimal import Decimal as D
import psycopg
from psycopg.rows import dict_row
from market_transport import BoundedReceiver
from not_core import MINUTE
import not_service,telegram_ui
from report_store import persist,persist_research

@unittest.skipUnless(os.getenv("NOT_TEST_DSN"),"requires disposable PostgreSQL NOT_TEST_DSN")
class PreflightE2E(unittest.TestCase):
    def setUp(self):
        self.c=psycopg.connect(os.environ["NOT_TEST_DSN"],autocommit=True,row_factory=dict_row)
        self.c.execute("CREATE SCHEMA not_qualification_test")
        self.c.execute("SET search_path=not_qualification_test")
        self.c.execute(Path("schema.sql").read_text())
    def tearDown(self):
        self.c.execute("SELECT pg_advisory_unlock_all()")
        self.c.execute("DROP SCHEMA not_qualification_test CASCADE")
        self.c.close()

    def test_market_to_db_to_all_telegram_buttons(self):
        start=24*60*MINUTE
        clock=[start-MINUTE];stop=threading.Event()
        frames=[]
        def frame(t,**data):frames.append(json.dumps(dict(data,_test_clock=t)))
        def trade(t,p,q,ident):frame(t,topic="publicTrade.NOTUSDT",data=[dict(i=str(ident),T=t,p=str(p),v=str(q),S="Buy")])
        frame(clock[0],topic="tickers.NOTUSDT",data={"nextFundingTime":str(start+120*MINUTE),"fundingRate":".0001"})
        for i in range(10):
            m=start+i*MINUTE
            trade(m+5000,98,10,2*i);trade(m+59000,100,1,2*i+1)
            frame(m+MINUTE,topic="kline.1.NOTUSDT",data=[dict(start=m,confirm=True,open="98",high="100",low="98",close="100",volume="11")])
            frame(m+MINUTE+4500,op="pong")
        end=start+10*MINUTE
        trade(end+5000,100,1,"entry")
        trade(end+7000,98,1,"target")
        frame(end+8000,op="pong",_test_done=True)
        class ScriptSocket:
            def __init__(self):self.frames=deque(frames);self.sent=[];self.closed=False
            def send(self,s):self.sent.append(json.loads(s))
            def recv(self):
                if self.frames:return self.frames.popleft()
                time.sleep(.005);raise TimeoutError()
            def close(self):self.closed=True
        class ClockReceiver(BoundedReceiver):
            def get(self,timeout=.25):
                item=super().get(timeout)
                if item:
                    frame=item[1];clock[0]=frame.pop("_test_clock")
                    if frame.pop("_test_done",False):stop.set()
                return item
        ws=ScriptSocket()
        cfg={"dsn":"test","fee":".00055","slip":".0002","notional":"100","ws":"wss://stream.bybit.com/v5/public/linear","book_diagnostics":False}
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"config.json";path.write_text(json.dumps(cfg))
            with patch("not_service.CFG",path),patch("not_service.now",side_effect=lambda:clock[0]),patch("not_service.db",side_effect=lambda _:nullcontext(self.c)),patch("not_service.backfill"),patch("not_service.backfill_tf"),patch("not_service.start_janitor"),patch("not_service.start_reports"),patch("not_service.system_health"),patch("not_service.BoundedReceiver",ClockReceiver),patch("not_service.websocket.create_connection",return_value=ws):
                timer=threading.Timer(12,stop.set);timer.start()
                try:not_service.run(stop)
                finally:timer.cancel()
        self.assertTrue(ws.closed)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM ticks").fetchone()["n"],22)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM minute_quality WHERE status='MATCH'").fetchone()["n"],10)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM clusters").fetchone()["n"],20)
        t=self.c.execute("SELECT * FROM trades").fetchone()
        self.assertIsNotNone(t);self.assertEqual(t["reason"],"TARGET");self.assertEqual(t["direction"],-1)
        self.assertEqual(t["context"]["signal_timeframe"],"1");self.assertGreaterEqual(t["gain"],D(".01"))
        self.assertEqual(self.c.execute("SELECT count(*) n FROM trades").fetchone()["n"],1)
        self.assertTrue(persist(self.c,cfg,start+3600000))
        self.assertTrue(persist_research(self.c,cfg,start+3600000))
        self.assertEqual(self.c.execute("SELECT data FROM report_snapshots WHERE kind='primary'").fetchone()["data"]["all"]["n"],1)

        # Real report SQL and command dispatcher; only Telegram network is mocked.
        commands=["Статистика","Сегодня","7 дней","30 дней","Статус","Уровни","Индикаторы","Сделка","История","Качество данных","Исследование POC","Достоверность","Сервис","Эксперименты","Архив статистики","Пауза","Продолжить"]
        tgstop=threading.Event();responses=[];polls=[]
        updates=[{"update_id":1,"message":{"chat":{"id":12,"type":"private"},"from":{"id":99},"text":"Пауза"}}]
        updates += [{"update_id":i+2,"message":{"chat":{"id":12,"type":"private"},"from":{"id":13},"text":cmd}} for i,cmd in enumerate(commands)]
        def post(url,**kwargs):
            result=MagicMock()
            if url.endswith("/getUpdates"):
                polls.append(kwargs["json"]["offset"])
                if len(polls)>1:tgstop.set()
                result.json.return_value={"ok":True,"result":updates if len(polls)==1 else []}
            else:
                responses.append(kwargs["json"])
                result.json.return_value={"ok":True,"result":{}}
                if len(responses)==len(commands):tgstop.set()
            return result
        with patch("telegram_ui.db",side_effect=lambda _:nullcontext(self.c)),patch("telegram_ui.requests.post",side_effect=post):
            timer=threading.Timer(12,tgstop.set);timer.start()
            try:telegram_ui.loop(dict(cfg,telegram_token="fake",telegram_chat_id="12",telegram_user_id="13"),tgstop)
            finally:timer.cancel()
        self.assertEqual(len(responses),len(commands))
        self.assertTrue(all(r["chat_id"]==12 and 0<len(r["text"])<=3800 for r in responses))
        texts=[r["text"] for r in responses]
        self.assertIn("Чистый PnL",texts[0]);self.assertIn("TARGET",texts[8])
        self.assertIn("Свёртки TF",texts[9]);self.assertIn("shadow",texts[13]);self.assertIn("PnL",texts[14])
        self.assertEqual(self.c.execute("SELECT value FROM settings WHERE key='paused'").fetchone()["value"],"false")
        self.assertEqual(self.c.execute("SELECT count(*) n FROM trades").fetchone()["n"],1)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM report_snapshots").fetchone()["n"],2)

if __name__=="__main__":unittest.main()
