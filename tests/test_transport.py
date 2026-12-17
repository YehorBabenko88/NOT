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
