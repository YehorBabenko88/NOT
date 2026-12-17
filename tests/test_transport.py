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
    def test_telegram_allowlist(self):
        self.assertTrue(authorized({"chat":{"id":12,"type":"private"},"from":{"id":13}},12,13))
        self.assertFalse(authorized({"chat":{"id":12,"type":"group"},"from":{"id":13}},12,13))
        self.assertFalse(authorized({"chat":{"id":12,"type":"private"},"from":{"id":99}},12,13))
        self.assertFalse(authorized({},12,13))

    def test_socket_dispatch_and_recovery(self):
        import json,tempfile,threading,websocket
        from pathlib import Path
        from not_service import run
        stop=threading.Event()
        c=MagicMock()
        c.__enter__.return_value=c
        c.execute.return_value.fetchone.return_value={"ok":True}
        ws1=MagicMock()
        ws1.recv.side_effect=websocket.WebSocketConnectionClosedException("test disconnect")
        ws2=MagicMock()
        def receive():
            stop.set()
            return json.dumps({"topic":"publicTrade.NOTUSDT","data":[{"i":"trade","T":1,"p":"1","v":"1","S":"Buy"}]})
        ws2.recv.side_effect=receive
        eng=MagicMock()
        eng.requires_reconnect=False
        with tempfile.TemporaryDirectory() as tmp:
            cfg=Path(tmp)/"config.json"
            cfg.write_text(json.dumps({"dsn":"test","fee":".00055","slip":".0002","notional":"100","ws":"wss://stream.bybit.com/v5/public/linear"}))
            with patch("not_service.CFG",cfg),patch("not_service.db",return_value=c),patch("not_service.backfill"),patch("not_service.refresh"),patch("not_service.gap") as gap,patch("not_service.Engine",return_value=eng),patch("not_service.websocket.create_connection",side_effect=[ws1,ws2]) as connect:
                run(stop)
            self.assertEqual(connect.call_count,2)
            self.assertTrue(any(x.args[1]=="stream/database failure" for x in gap.call_args_list))
            eng.tick.assert_called_once()
            self.assertIn("publicTrade.NOTUSDT",ws2.send.call_args_list[0].args[0])
            self.assertTrue(ws1.close.called and ws2.close.called)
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
