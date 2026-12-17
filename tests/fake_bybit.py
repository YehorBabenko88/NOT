"""Deterministic local stand-in for the Bybit V5 public REST/WS API, with fault injection.
Used only by tests/soak.py (requires `pip install websockets`). Not a market model:
prices follow a smooth oscillation so naked delta POCs form and get revisited."""
import asyncio, json, math, random, threading, time
from decimal import Decimal as D
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from websockets.asyncio.server import serve

MINUTE = 60000
STEP = 100            # one trade every 100 ms
BASE, AMP, PERIOD = 0.006, 0.045, 14*MINUTE
Q = D("0.0000001")
DUR = {"D": 86400000, "W": 604800000}
INTERVALS = ("1","3","5","15","30","60","120","240","360","720","D","W","M")

def now(): return time.time_ns()//1000000

def price(t, n=0):
    jitter = (n*2654435761 % 21 - 10) * 1e-7
    return D(repr(BASE*(1+AMP*math.sin(2*math.pi*t/PERIOD)) + jitter)).quantize(Q)

def boundary(tf, t):
    if tf == "M":
        g = time.gmtime(t//1000)
        return int(time.mktime((g.tm_year, g.tm_mon, 1, 0, 0, 0, 0, 0, 0)) - time.timezone)*1000
    if tf == "W": return ((t//86400000+3)//7*7-3)*86400000
    return t//(DUR.get(tf) or int(tf)*MINUTE)*(DUR.get(tf) or int(tf)*MINUTE)

def next_boundary(tf, t):
    if tf == "M":
        g = time.gmtime(t//1000)
        y, m = (g.tm_year+1, 1) if g.tm_mon == 12 else (g.tm_year, g.tm_mon+1)
        return int(time.mktime((y, m, 1, 0, 0, 0, 0, 0, 0)) - time.timezone)*1000
    return t+(DUR.get(tf) or int(tf)*MINUTE)

class Market:
    def __init__(self):
        self.start = now()
        self.bursts = set()         # minutes with an extra 20000-trade burst
        self.lock = threading.Lock()
        self.cache = {}
    def trades(self, a, b):
        """All trades with a <= T < b, chronological, deterministic."""
        out = []
        n = -(-(a-37)//STEP)
        while n*STEP+37 < b:
            t = n*STEP+37; r = random.Random(n)
            out.append(dict(T=t, i=f"n{n}", p=price(t, n), v=D(r.randint(1, 50)), S="Buy" if r.random() < .5 else "Sell"))
            n += 1
        for m in sorted(self.bursts):
            for j in range(20000):
                t = m+30000+j//20
                if a <= t < b:
                    r = random.Random(-j-m)
                    out.append(dict(T=t, i=f"b{m}-{j}", p=price(t, j), v=D(r.randint(1, 3)), S="Buy" if r.random() < .5 else "Sell"))
        out.sort(key=lambda x: (x["T"], x["i"]))
        return out
    def minute(self, m, upto=None):
        """1m candle (o,h,l,c,v) or None. Old history uses a cheap formula candle."""
        upto = min(upto or now(), m+MINUTE)
        if m+MINUTE <= self.start-3600000:
            o, c = price(m), price(m+MINUTE-1)
            return (o, max(o, c)+Q, min(o, c)-Q, c, D(1))
        closed = upto == m+MINUTE
        if closed and m in self.cache: return self.cache[m]
        ts = self.trades(m, upto)
        if not ts: return None
        ps = [x["p"] for x in ts]
        row = (ps[0], max(ps), min(ps), ps[-1], sum((x["v"] for x in ts), D(0)))
        if closed: self.cache[m] = row
        return row
    def candle(self, tf, s, upto=None):
        end = min(next_boundary(tf, s), upto or now())
        rows = [r for r in (self.minute(m, upto) for m in range(s, end, MINUTE)) if r]
        if not rows: return None
        return (rows[0][0], max(r[1] for r in rows), min(r[2] for r in rows), rows[-1][3], sum((r[4] for r in rows), D(0)))

class Faults:
    down = False        # "internet loss": WS refuses/drops, REST 503
    silent = False      # half-open: connection alive, nothing delivered, pings ignored
    malformed = False   # next trade batch carries a corrupt price
    duplicate = False   # next trade batch is sent twice
    late = False        # one trade older than the watermark
    bad_volume = False  # next 1m confirmation reports a wrong volume
    rest_bad_rows = False

def kline_row(tf, s, c):
    return [str(s), str(c[0]), str(c[1]), str(c[2]), str(c[3]), str(c[4]), "0"]

def make_rest(market, faults):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def do_GET(self):
            if faults.down:
                self.send_response(503); self.end_headers(); return
            u = urlparse(self.path); q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path.endswith("instruments-info"):
                res = {"list": [{"symbol": "NOTUSDT", "status": "Trading", "launchTime": str(market.start-6*3600000)}]}
            elif u.path.endswith("funding/history"):
                at=int(q["endTime"])
                res={"list":[{"fundingRateTimestamp":str(at),"fundingRate":"0.0001","symbol":"NOTUSDT"}]}
            elif u.path.endswith("mark-price-kline"):
                at=int(q["start"]);v=str(price(at))
                res={"list":[[str(at),v,v,v,v]]}
            elif u.path.endswith("kline"):
                tf = q["interval"]; a = int(q["start"]); b = int(q["end"]); lim = int(q.get("limit", 200))
                out = []; s = boundary(tf, a)
                while s <= b and len(out) < lim:
                    if s >= a:
                        c = market.candle(tf, s)
                        if c: out.append(kline_row(tf, s, c))
                    s = next_boundary(tf, s)
                if faults.rest_bad_rows and out: out[0] = [out[0][0], "x", "1", "1", "1", "1", "0"]
                res = {"list": out[::-1]}
            else:
                self.send_response(404); self.end_headers(); return
            body = json.dumps({"retCode": 0, "retMsg": "OK", "result": res}).encode()
            self.send_response(200); self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    return H

class Exchange:
    def __init__(self, rest_port=18080, ws_port=18081):
        self.market = Market(); self.faults = Faults(); self.connections = set()
        self.rest_port, self.ws_port = rest_port, ws_port
        self.stats = dict(connections=0, trades_sent=0, refused=0)
    def start(self):
        self.http = ThreadingHTTPServer(("127.0.0.1", self.rest_port), make_rest(self.market, self.faults))
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(self._serve(), self.loop).result()
    async def _serve(self):
        self.server = await serve(self.handler, "127.0.0.1", self.ws_port, ping_interval=None, max_size=2**24)
    def drop_all(self):
        async def drop():
            for ws in list(self.connections):
                ws.transport.abort()      # abrupt TCP loss, no close frame
        asyncio.run_coroutine_threadsafe(drop(), self.loop).result()
    async def handler(self, ws):
        if self.faults.down:
            self.stats["refused"] += 1; ws.transport.abort(); return
        self.stats["connections"] += 1; self.connections.add(ws)
        f = self.faults; m = self.market
        try:
            sub = json.loads(await ws.recv())
            await ws.send(json.dumps({"success": True, "ret_msg": "", "op": "subscribe", "conn_id": "x"}))
            def funding(): return (now()//(30*MINUTE)+1)*30*MINUTE
            await ws.send(json.dumps({"topic": "tickers.NOTUSDT", "type": "snapshot", "ts": now(),
                                      "data": {"symbol": "NOTUSDT", "fundingRate": "0.0001", "nextFundingTime": str(funding())}}))
            sent = now(); next_min = boundary("1", sent)+MINUTE; last_fund = funding()
            async def reader():
                try:
                    async for raw in ws:
                        if f.silent: continue
                        if json.loads(raw).get("op") == "ping":
                            await ws.send(json.dumps({"success": True, "ret_msg": "pong", "op": "ping"}))
                except Exception:
                    pass
            rt = asyncio.ensure_future(reader())
            while not rt.done():
                await asyncio.sleep(STEP/1000)
                if f.down: ws.transport.abort(); break
                t = now()
                if f.silent:
                    sent = t; next_min = boundary("1", t)+MINUTE; continue
                batch = m.trades(sent, t); sent = t
                if batch:
                    data = [dict(T=x["T"], s="NOTUSDT", S=x["S"], v=str(x["v"]), p=str(x["p"]), L="PlusTick", i=x["i"], BT=False) for x in batch]
                    if f.malformed: data[0]["p"] = "abc"; f.malformed = False
                    if f.late:
                        data.append(dict(data[-1], T=data[-1]["T"]-20000, i="late-"+str(t))); f.late = False
                    msg = json.dumps({"topic": "publicTrade.NOTUSDT", "type": "snapshot", "ts": t, "data": data})
                    await ws.send(msg); self.stats["trades_sent"] += len(data)
                    if f.duplicate: await ws.send(msg); f.duplicate = False
                if funding() != last_fund:
                    last_fund = funding()
                    await ws.send(json.dumps({"topic": "tickers.NOTUSDT", "type": "delta", "ts": t, "data": {"symbol": "NOTUSDT", "nextFundingTime": str(last_fund), "fundingRate": "0.0001"}}))
                if t >= next_min+500:
                    edge = next_min; next_min += MINUTE
                    for tf in INTERVALS:
                        s = boundary(tf, edge-1)
                        if next_boundary(tf, s) != edge: continue
                        c = m.candle(tf, s, edge)
                        if not c: continue
                        vol = c[4]+1 if (tf == "1" and f.bad_volume) else c[4]
                        if tf == "1": f.bad_volume = False
                        await ws.send(json.dumps({"topic": f"kline.{tf}.NOTUSDT", "type": "snapshot", "ts": t, "data": [
                            {"start": s, "end": edge-1, "interval": tf, "open": str(c[0]), "high": str(c[1]), "low": str(c[2]),
                             "close": str(c[3]), "volume": str(vol), "turnover": "0", "confirm": True, "timestamp": t}]}))
            rt.cancel()
        except Exception:
            pass
        finally:
            self.connections.discard(ws)
