"""Pre-install review checks: retention of growing tables, log redaction, Telegram
notifications/poison commands and the clock check. Synthetic data only."""
import json,logging,os,threading,unittest
from pathlib import Path
from unittest.mock import patch,MagicMock
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DAY=86400000;HOUR=3600000

class RedactionTests(unittest.TestCase):
    def test_filter_masks_token_and_password(self):
        from not_service import Redact
        token="123456789:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        f=Redact({"telegram_token":token,"dsn":"host=x dbname=y user=z password=s3cr3tpass"})
        rec=logging.LogRecord("not",logging.WARNING,"",0,"GET https://api.telegram.org/bot%s/getUpdates dsn=%s",
                              (token,"host=x dbname=y user=z password=s3cr3tpass"),None)
        self.assertTrue(f.filter(rec))
        text=rec.getMessage()
        self.assertNotIn(token,text);self.assertNotIn("s3cr3tpass",text);self.assertIn("***",text)
        # Unknown token shape is still caught by pattern.
        rec=logging.LogRecord("not",logging.WARNING,"",0,"bot987654321:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB postgresql://u:p@h/d",(),None)
        Redact().filter(rec)
        self.assertNotIn("BBBB",rec.getMessage());self.assertNotIn("u:p@",rec.getMessage())

    def test_log_lines_have_utc_timestamps(self):
        import tempfile,not_service
        with tempfile.TemporaryDirectory() as tmp:
            try:
                not_service.setup_logging(str(Path(tmp)/"stop.flag"),{"telegram_token":"123456789:"+"C"*35})
                logging.getLogger("not").warning("x bot123456789:%s","C"*35)
                for h in logging.getLogger().handlers:h.flush()
                line=(Path(tmp)/"service.log").read_text(encoding="utf-8")
            finally:
                for h in list(logging.getLogger().handlers):
                    logging.getLogger().removeHandler(h);h.close()
        self.assertRegex(line,r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}Z WARNING ")
        self.assertNotIn("CCCC",line)

class ClockTests(unittest.TestCase):
    def test_clock_skew_measured_without_retries(self):
        import not_service
        resp=MagicMock();resp.json.return_value={"result":{"timeSecond":"1","timeNano":str(10**18)}}
        with patch("not_service.requests.get",return_value=resp) as get,patch("not_service.time.time_ns",return_value=10**18+5000*10**6):
            data=not_service.clock_check({"rest":"https://example.invalid"})
        self.assertEqual(data["skew_ms"],5000);get.assert_called_once()
        with patch("not_service.requests.get",side_effect=OSError("down")) as get:
            self.assertEqual(not_service.clock_check({"rest":"https://example.invalid"})["error"],"OSError")
        get.assert_called_once()
        self.assertIsNone(not_service.clock_check({}))

@unittest.skipUnless(os.getenv("NOT_TEST_DSN"),"requires disposable PostgreSQL NOT_TEST_DSN")
class DBPreinstall(unittest.TestCase):
    def setUp(self):
        self.c=psycopg.connect(os.environ["NOT_TEST_DSN"],autocommit=True,row_factory=dict_row)
        self.c.execute("CREATE SCHEMA not_preinstall_test");self.c.execute("SET search_path=not_preinstall_test")
        self.c.execute(Path("schema.sql").read_text())
    def tearDown(self):
        self.c.execute("DROP SCHEMA not_preinstall_test CASCADE");self.c.close()

    def test_growing_diagnostics_are_bounded(self):
        from not_service import cleanup
        t=400*DAY;old=t-200*DAY
        for tf in ("1","5","60","D"):
            self.c.execute("INSERT INTO analytics_history VALUES (%s,%s,'{}'),(%s,%s,'{}')",(tf,old,tf,t-DAY))
        for tf in ("5","D"):
            self.c.execute("INSERT INTO rollup_audit VALUES (%s,%s,1,1,'MATCH','{}',0),(%s,%s,1,1,'MATCH','{}',0)",(tf,old,tf,t-DAY))
        day0=old//DAY*DAY
        for h in range(24):
            self.c.execute("INSERT INTO report_snapshots VALUES ('primary',%s,'{}')",(day0+h*HOUR,))
        for h in range(3):
            self.c.execute("INSERT INTO report_snapshots VALUES ('primary',%s,'{}')",(t-h*HOUR,))
        self.c.execute("INSERT INTO report_snapshots VALUES ('shadow_7d',%s,'{}')",(day0+5*HOUR,))
        with patch("not_service.now",return_value=t):
            removed=cleanup(self.c,{},batch=5)
        self.assertEqual(removed["analytics_history"],2)
        left={(r["tf"],r["start_ms"]) for r in self.c.execute("SELECT tf,start_ms FROM analytics_history")}
        self.assertEqual(left,{("1",t-DAY),("5",t-DAY),("60",old),("60",t-DAY),("D",old),("D",t-DAY)})
        self.assertEqual(removed["rollup_audit"],1)
        self.assertEqual(self.c.execute("SELECT count(*) n FROM rollup_audit").fetchone()["n"],3)
        # Old day thinned to its last hourly snapshot; recent and single ones untouched.
        self.assertEqual(removed["report_snapshots"],23)
        rows=[(r["kind"],r["asof_ms"]) for r in self.c.execute("SELECT kind,asof_ms FROM report_snapshots ORDER BY kind,asof_ms")]
        self.assertIn(("primary",day0+23*HOUR),rows);self.assertIn(("shadow_7d",day0+5*HOUR),rows)
        self.assertEqual(len(rows),5)

    def _trade(self,minute,closed=None):
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (%s,1,1,1,1,0,'USED')",(minute,))
        row=self.c.execute("""INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip)
            VALUES (%s,%s,1,1,1.02,.97,.015,100,.00055,.0002) RETURNING id""",(minute,minute+60000)).fetchone()
        if closed:self.c.execute("UPDATE trades SET closed_ms=%s,exit=1.02,reason='TARGET',gain=.015 WHERE id=%s",(closed,row["id"]))
        return row["id"]

    def test_notifications_start_at_current_history_then_report_new_trades(self):
        from telegram_ui import pending_notifications
        from not_service import setting
        self._trade(0,closed=120000)
        msgs,state=pending_notifications(self.c)
        self.assertEqual(msgs,[])                       # no replay of old history
        tid=self._trade(600000)
        msgs,state=pending_notifications(self.c)
        self.assertEqual(len(msgs),1);self.assertIn("вход #%d"%tid,msgs[0])
        setting(self.c,"tg_notified",json.dumps(state))
        self.c.execute("UPDATE trades SET closed_ms=700000,exit=1.02,reason='TARGET',gain=.015 WHERE id=%s",(tid,))
        msgs,state=pending_notifications(self.c)
        self.assertEqual(len(msgs),1);self.assertIn("выход #%d TARGET"%tid,msgs[0])
        setting(self.c,"tg_notified",json.dumps(state))
        self.assertEqual(pending_notifications(self.c)[0],[])

class TelegramPoisonTests(unittest.TestCase):
    def test_failing_command_is_skipped_after_three_attempts(self):
        import telegram_ui
        stop=threading.Event();sent=[];polls=[]
        c=MagicMock();c.__enter__.return_value=c
        def execute(sql,*a):
            if "FROM trades" in sql and "closed_ms IS NULL" in sql:raise RuntimeError("deterministic failure")
            r=MagicMock();r.fetchone.return_value=None;r.fetchall.return_value=[];return r
        c.execute.side_effect=execute
        c.transaction.return_value.__enter__.return_value=None
        def post(url,**kw):
            r=MagicMock()
            if url.endswith("getUpdates"):
                polls.append(kw["json"]["offset"])
                res=[{"update_id":5,"message":{"chat":{"id":12,"type":"private"},"from":{"id":13},"text":"Сделка"}}] if len(polls)<=3 else []
                if len(polls)>4:stop.set()
                r.json.return_value={"ok":True,"result":res}
            else:
                sent.append(kw["json"]["text"]);r.json.return_value={"ok":True,"result":{}}
            return r
        with patch("telegram_ui.db",return_value=c),patch("telegram_ui.requests.post",side_effect=post),patch.object(stop,"wait",return_value=False):
            telegram_ui.loop({"telegram_token":"fake","telegram_chat_id":"12","telegram_user_id":"13","telegram_notify":"false"},stop)
        self.assertEqual(polls[:4],[0,0,0,6])
        self.assertEqual(len(sent),1);self.assertIn("не выполнена",sent[0])

if __name__=="__main__":unittest.main()
