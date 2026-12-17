"""Public-data only NOTUSDT paper simulator. Run from protected service directory."""
import json, logging, os, time, threading
from pathlib import Path
from decimal import Decimal as D
from datetime import datetime, timezone
from collections import deque
import requests
import websocket
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from not_core import Policy, cluster, candidate, exit_trade, indicators, untouched_extrema, target_bounds, MINUTE

ROOT=Path(__file__).resolve().parent
CFG=Path(os.environ.get("NOT_CONFIG",str(ROOT/"config.json")))
LOG=logging.getLogger("not")
INTERVALS=("1","3","5","15","30","60","120","240","360","720","D","W","M")
PERIODS=(9,20,50,100,200)

def now(): return time.time_ns()//1000000
_last_beat=0
def heartbeat():
    global _last_beat
    flag=os.environ.get("NOT_STOP")
    t=time.monotonic()
    if flag and t-_last_beat>=1:
        Path(flag).with_name("heartbeat").touch()
        _last_beat=t
def boundary(tf,t):
    dt=datetime.fromtimestamp(t/1000,timezone.utc)
    if tf=="M": dt=dt.replace(day=1,hour=0,minute=0,second=0,microsecond=0)
    elif tf=="W":
        return ((t//86400000+3)//7*7-3)*86400000
    elif tf=="D": return t//86400000*86400000
    else: return t//(int(tf)*MINUTE)*(int(tf)*MINUTE)
    return int(dt.timestamp()*1000)
def next_boundary(tf,t):
    if tf=="M":
        dt=datetime.fromtimestamp(t/1000,timezone.utc)
        return int(dt.replace(year=dt.year+(dt.month==12),month=dt.month%12+1,day=1).timestamp()*1000)
    return t+({"D":86400000,"W":604800000}.get(tf) or int(tf)*MINUTE)
def rest(cfg,path,**params):
    params.update(category="linear",symbol="NOTUSDT")
    for attempt in range(5):
        try:
            r=requests.get(cfg["rest"]+"/v5/market/"+path,params=params,timeout=(5,15))
            r.raise_for_status()
            j=r.json()
            if j["retCode"]!=0: raise RuntimeError("Bybit retCode "+str(j["retCode"]))
            return j["result"]
        except (requests.RequestException,RuntimeError,ValueError):
            if attempt==4: raise
            time.sleep(2**attempt)
def db(cfg): return psycopg.connect(cfg["dsn"],row_factory=dict_row,autocommit=True,options="-c statement_timeout=60000 -c lock_timeout=15000",keepalives_idle=30,keepalives_interval=10,keepalives_count=3)
def setting(c,k,v):
    c.execute("INSERT INTO settings VALUES (%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(k,str(v)))
def candle(c,tf,row):
    c.execute("INSERT INTO candles VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(tf,start_ms) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v",(tf,int(row[0]),*[D(x) for x in row[1:6]]))
def store_window(c,tf,pos,upper,rows):
    expected=set()
    t=pos
    while t<upper:
        expected.add(t);t=next_boundary(tf,t)
    actual={int(row[0]):row for row in rows if pos<=int(row[0])<upper}
    for row in actual.values():candle(c,tf,row)
    missing=len(expected-actual.keys())
    if missing:
        c.execute("INSERT INTO history_gaps VALUES (%s,%s,%s,%s,%s) ON CONFLICT(tf,start_ms,end_ms) DO UPDATE SET missing_count=excluded.missing_count,checked_ms=excluded.checked_ms",(tf,pos,upper,missing,now()))
    else:
        c.execute("DELETE FROM history_gaps WHERE tf=%s AND start_ms=%s AND end_ms=%s",(tf,pos,upper))
    return missing
def backfill(c,cfg,stop):
    info=rest(cfg,"instruments-info")["list"][0]
    if info["status"]!="Trading": raise RuntimeError("NOTUSDT not trading")
    launch=int(info["launchTime"])
    for tf in INTERVALS:
        heartbeat()
        setting(c,"history_progress",tf)
        end=boundary(tf,now())
        saved=c.execute("SELECT next_ms FROM history_cursor WHERE tf=%s",(tf,)).fetchone()
        pos=saved["next_ms"] if saved else boundary(tf,launch)
        while pos<end and not stop.is_set():
            # Forward checkpoint; window <= 1000 native candles, REST returns reverse order.
            upper=min(end,pos+1000*({"D":86400000,"W":604800000,"M":2419200000}.get(tf) or int(tf)*MINUTE))
            upper=boundary(tf,upper)
            if upper<=pos: upper=min(end,next_boundary(tf,pos))
            rows=rest(cfg,"kline",interval=tf,start=pos,end=upper-1,limit=1000)["list"]
            with c.transaction():
                store_window(c,tf,pos,upper,rows)
                c.execute("INSERT INTO history_cursor VALUES (%s,%s) ON CONFLICT(tf) DO UPDATE SET next_ms=greatest(history_cursor.next_ms,excluded.next_ms)",(tf,upper))
            pos=upper
            heartbeat()
            time.sleep(.12)
        if stop.is_set(): return
    # Revisit oldest unverified windows, bounded work per reconnect.
    for r in c.execute("SELECT tf,start_ms,end_ms FROM history_gaps ORDER BY checked_ms LIMIT 25").fetchall():
        if stop.is_set():return
        rows=rest(cfg,"kline",interval=r["tf"],start=r["start_ms"],end=r["end_ms"]-1,limit=1000)["list"]
        with c.transaction():store_window(c,r["tf"],r["start_ms"],r["end_ms"],rows)
        heartbeat()
        time.sleep(.12)
    setting(c,"history_progress","complete; gaps tracked separately")
    annual(c)
def annual(c):
    # Annual candles derived from confirmed monthly candles, current year excluded.
    with c.transaction():
        c.execute("""INSERT INTO candles
        SELECT 'Y', (extract(epoch from date_trunc('year',to_timestamp(start_ms/1000.0) AT TIME ZONE 'UTC'))*1000)::bigint,
        (array_agg(o ORDER BY start_ms))[1],max(h),min(l),(array_agg(c ORDER BY start_ms DESC))[1],sum(v)
        FROM candles WHERE tf='M' AND to_timestamp(start_ms/1000.0)<date_trunc('year',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
        GROUP BY 2 ON CONFLICT(tf,start_ms) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v""")
def refresh(c,tf):
    rows=c.execute("SELECT start_ms,h,l,c FROM candles WHERE tf=%s ORDER BY start_ms",(tf,)).fetchall() if tf in ("60","D","W","M","Y") else list(reversed(c.execute("SELECT start_ms,h,l,c FROM candles WHERE tf=%s ORDER BY start_ms DESC LIMIT 2000",(tf,)).fetchall()))
    if not rows:return
    # Avoid loading minute history into Python; EMA/SMA for latest 2000 closed bars is a documented approximation.
    vals=indicators([r["c"] for r in rows[-2000:]])
    data={str(k):[str(x) for x in v] for k,v in vals.items()}
    old=c.execute("SELECT data FROM analytics WHERE tf=%s",(tf,)).fetchone()
    crosses=[]
    if old:
        for k,v in data.items():
            prior=old["data"].get("ma",{}).get(k)
            if prior and (D(prior[0])-D(prior[1]))*(D(v[0])-D(v[1]))<0:crosses.append(k)
    pairs=[];price_cross=[]
    if old:
        prev=old["data"].get("ma",{})
        for a,b in (("9","20"),("20","50"),("50","100"),("50","200"),("100","200")):
            if all(n in data and n in prev for n in (a,b)):
                for j,kind in enumerate(("SMA","EMA")):
                    before=D(prev[a][j])-D(prev[b][j]);after=D(data[a][j])-D(data[b][j])
                    if before*after<0 or (before!=0 and after==0):pairs.append([kind,a,b,"UP" if after>before else "DOWN"])
        if "close" in old["data"]:
            for n in sorted(data.keys() & prev.keys()):
                for j,kind in enumerate(("SMA","EMA")):
                    before=D(old["data"]["close"])-D(prev[n][j]);after=rows[-1]["c"]-D(data[n][j])
                    if before*after<0 or (before!=0 and after==0):price_cross.append([kind,n,"UP" if after>before else "DOWN"])
    c.execute("INSERT INTO analytics VALUES (%s,%s,%s) ON CONFLICT(tf) DO UPDATE SET start_ms=excluded.start_ms,data=excluded.data",(tf,rows[-1]["start_ms"],Jsonb({"ma":data,"sma_ema_cross":crosses,"period_cross":pairs,"price_cross":price_cross,"close":str(rows[-1]["c"])})))
    if tf in ("60","D","W","M","Y"):
        c.execute("DELETE FROM levels WHERE tf=%s",(tf,))
        levels=untouched_extrema((r["start_ms"],r["h"],r["l"]) for r in rows)
        with c.cursor() as cur:
            cur.executemany("INSERT INTO levels VALUES (%s,%s,%s,%s)",[(tf,*r) for r in levels])
        last=rows[-1]
        after=next_boundary(tf,last["start_ms"]) if tf!="Y" else int(datetime(datetime.fromtimestamp(last["start_ms"]/1000,timezone.utc).year+1,1,1,tzinfo=timezone.utc).timestamp()*1000)
        lowhigh=c.execute("SELECT min(l) AS lo,max(h) AS hi FROM candles WHERE tf='1' AND start_ms>=%s",(after,)).fetchone()
        recent=c.execute("SELECT min(p) AS lo,max(p) AS hi FROM ticks WHERE ts>=%s",(after,)).fetchone()
        values=[x for x in (last["c"],lowhigh["lo"],lowhigh["hi"],recent["lo"],recent["hi"]) if x is not None]
        if lowhigh["lo"] is not None or recent["lo"] is not None:
            c.execute("DELETE FROM levels WHERE tf=%s AND price BETWEEN %s AND %s",(tf,min(values),max(values)))
def close(c,trade,price,ts,policy,outage=False):
    # The fee/slippage model is frozen at entry even if config has changed.
    p=Policy(fee=trade["fee"],slip=trade["slip"])
    result=exit_trade(trade,price,p,outage)
    if result:
        c.execute("UPDATE trades SET closed_ms=%s,exit=%s,reason=%s,gain=%s WHERE id=%s AND closed_ms IS NULL",(ts,result["exit"],result["reason"],result["gain"],trade["id"]))
    return result
def gap(c,reason,policy):
    with c.transaction():
        trade=c.execute("SELECT * FROM trades WHERE closed_ms IS NULL FOR UPDATE").fetchone()
        if trade:close(c,trade,trade["stop"],now(),policy,True)
        last=c.execute("SELECT max(ts) AS ts FROM ticks").fetchone()["ts"]
        start=boundary("1",min(last,now())) if last is not None else boundary("1",now())
        c.execute("UPDATE profiles SET state='SUSPENDED',suspended_ms=%s WHERE state='OPEN'",(start,))
        c.execute("INSERT INTO gaps(ts,reason) VALUES (%s,%s)",(now(),reason))
        setting(c,"status","RECOVERING")
def reconcile_profiles(c,through):
    """OHLC can prove non-touch, not reconstruct a missing cluster."""
    for r in c.execute("SELECT DISTINCT suspended_ms FROM profiles WHERE state='SUSPENDED'").fetchall():
        start=r["suspended_ms"]
        if start is None or start>through:
            c.execute("UPDATE profiles SET state='UNKNOWN' WHERE state='SUSPENDED' AND suspended_ms IS NOT DISTINCT FROM %s",(start,))
            continue
        cov=c.execute("SELECT count(*) AS n,min(l) AS lo,max(h) AS hi FROM candles WHERE tf='1' AND start_ms BETWEEN %s AND %s",(start,through)).fetchone()
        if cov["n"]!=(through-start)//MINUTE+1:
            c.execute("UPDATE profiles SET state='UNKNOWN' WHERE state='SUSPENDED' AND suspended_ms=%s",(start,))
            continue
        live=c.execute("SELECT min(p) AS lo,max(p) AS hi FROM ticks WHERE ts>=%s",(through+MINUTE,)).fetchone()
        lo=min(cov["lo"],live["lo"]) if live["lo"] is not None else cov["lo"]
        hi=max(cov["hi"],live["hi"]) if live["hi"] is not None else cov["hi"]
        c.execute("UPDATE profiles SET state=CASE WHEN delta_poc BETWEEN %s AND %s THEN 'TOUCHED' ELSE 'OPEN' END,suspended_ms=NULL WHERE state='SUSPENDED' AND suspended_ms=%s",(lo,hi,start))

class Engine:
    def __init__(self,c,policy):
        self.c=c;self.policy=policy;self.first=boundary("1",now())+MINUTE
        self.last=None;self.good=deque(maxlen=policy.warmup);self.pending={}
        self.watermark=0;self.next_funding=None;self.requires_reconnect=False
    def invalidate(self,reason):
        gap(self.c,reason,self.policy)
        self.good.clear();self.pending.clear();self.first=boundary("1",now())+MINUTE
        self.last=None;self.watermark=0;self.requires_reconnect=True
    def tick(self,t):
        c=self.c;ts=int(t["T"]);p=D(t["p"]);q=D(t["v"])
        if not (p>0 and q>0 and t["S"] in ("Buy","Sell")):raise ValueError("Malformed trade")
        row=c.execute("INSERT INTO ticks VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING id",(t["i"],ts,p,q,t["S"])).fetchone()
        if not row:return
        m=boundary("1",ts)
        if now()-ts>30000 or ts-now()>5000:
            self.invalidate("stale trade or local clock skew")
            return
        if ts<self.watermark:
            c.execute("UPDATE profiles SET state='UNKNOWN' WHERE minute=%s",(m,))
            older=m<boundary("1",self.watermark)
            self.invalidate("late tick after observed market decision")
            if older:
                c.execute("UPDATE profiles SET state='UNKNOWN' WHERE state='SUSPENDED'")
            return
        if self.good and ts>=self.good[-1]+3*MINUTE:
            self.invalidate("missing minute confirmation")
            return
        prev=self.last or p;self.last=p;self.watermark=ts
        c.execute("UPDATE profiles SET state='TOUCHED',touched_ms=%s WHERE state='OPEN' AND minute+60000<=%s AND delta_poc BETWEEN %s AND %s",(ts,ts,min(prev,p),max(prev,p)))
        c.execute("DELETE FROM levels WHERE price BETWEEN %s AND %s",(min(prev,p),max(prev,p)))
        trade=c.execute("SELECT * FROM trades WHERE closed_ms IS NULL FOR UPDATE").fetchone()
        if trade:
            # Funding settlement is not assumed free: exit before the boundary.
            if not trade["funding_at"] or ts>=trade["funding_at"]:
                close(c,trade,p,ts,self.policy,True)
            elif close(c,trade,p,ts,self.policy):
                return
            elif ts>=trade["funding_at"]-60000:
                pol=Policy(fee=trade["fee"],slip=trade["slip"])
                from not_core import execution,net_return
                x=execution(p,trade["direction"],pol,False)
                g=net_return(trade["entry"],x,trade["direction"],pol.fee)
                c.execute("UPDATE trades SET closed_ms=%s,exit=%s,gain=%s,reason='FUNDING_GUARD' WHERE id=%s",(ts,x,g,trade["id"]))
            return
        if len(self.good)<self.policy.warmup or now()-ts>5000:return
        if not self.next_funding or self.next_funding-ts<120000:return
        if c.execute("SELECT value FROM settings WHERE key='paused'").fetchone()["value"]=="true":return
        short_bound,long_bound=target_bounds(p,self.policy)
        short=c.execute("SELECT minute,delta_poc FROM profiles WHERE state='OPEN' AND minute+60000<=%s AND delta_poc<=%s ORDER BY delta_poc DESC,minute DESC LIMIT 1",(ts,short_bound)).fetchone()
        long=c.execute("SELECT minute,delta_poc FROM profiles WHERE state='OPEN' AND minute+60000<=%s AND delta_poc>=%s ORDER BY delta_poc ASC,minute DESC LIMIT 1",(ts,long_bound)).fetchone()
        for level in sorted((x for x in (short,long) if x),key=lambda x:(abs(x["delta_poc"]-p),-x["minute"])):
            signal=candidate(p,level["delta_poc"],self.policy)
            if not signal:continue
            context={r["tf"]:r["data"] for r in c.execute("SELECT tf,data FROM analytics")}
            context["cluster"]={k:str(v) for k,v in c.execute("SELECT delta,buy,sell,volume_poc FROM profiles WHERE minute=%s",(level["minute"],)).fetchone().items()}
            nearest=c.execute("SELECT tf,kind,price FROM levels ORDER BY abs(price-%s) LIMIT 10",(p,)).fetchall()
            context["nearest_levels"]=[{k:str(v) for k,v in r.items()} for r in nearest]
            c.execute("INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip,funding_at,context) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",(level["minute"],ts,signal["direction"],signal["entry"],signal["target"],signal["stop"],signal["potential"],self.policy.notional,self.policy.fee,self.policy.slip,self.next_funding,Jsonb(context)))
            c.execute("UPDATE profiles SET state='USED' WHERE minute=%s",(level["minute"],))
            break
    def confirm(self,tf,k):
        if not k["confirm"]:return
        m=int(k["start"])
        candle(self.c,tf,[m,k["open"],k["high"],k["low"],k["close"],k["volume"]])
        self.c.execute("UPDATE history_cursor SET next_ms=%s WHERE tf=%s AND next_ms=%s",(next_boundary(tf,m),tf,m))
        if tf=="1":
            self.pending[m]=(k,now()+3000)
        else:
            refresh(self.c,tf)
            if tf=="M":
                annual(self.c)
                refresh(self.c,"Y")
    def finalize(self):
        c=self.c
        for m,(k,due) in sorted(list(self.pending.items())):
            if now()<due:continue
            del self.pending[m]
            if m<self.first:continue
            if c.execute("SELECT 1 FROM profiles WHERE minute=%s",(m,)).fetchone():continue
            rows=c.execute("SELECT p,q,side FROM ticks WHERE ts>=%s AND ts<%s ORDER BY ts,id",(m,m+MINUTE)).fetchall()
            profile=cluster((r["p"],r["q"],r["side"]) for r in rows)
            # Volume agreement is necessary but not a proof of tick completeness.
            if (not profile or profile["buy"]+profile["sell"]!=D(k["volume"]) or
                min(profile["bins"])!=D(k["low"]) or max(profile["bins"])!=D(k["high"])):
                self.invalidate("minute volume or price range mismatch");return
            target=profile["delta_poc"]
            later=c.execute("SELECT min(p) AS lo,max(p) AS hi FROM ticks WHERE ts>=%s",(m+MINUTE,)).fetchone()
            lo=min(D(k["close"]),later["lo"]) if later["lo"] is not None else D(k["close"])
            hi=max(D(k["close"]),later["hi"]) if later["hi"] is not None else D(k["close"])
            state="TOUCHED" if later["lo"] is not None and lo<=target<=hi else "OPEN"
            # An equal candle close is not an eligible naked level: next tick would touch it.
            if target==D(k["close"]):state="TOUCHED"
            if profile["delta_at_poc"]==0:state="UNKNOWN"
            c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (%s,%s,%s,%s,%s,%s,%s)",(m,profile["volume_poc"],target,profile["delta_at_poc"],profile["buy"],profile["sell"],state))
            with c.cursor() as cur:
                cur.executemany("INSERT INTO clusters VALUES (%s,%s,%s,%s)",[(m,p,*vol) for p,vol in profile["bins"].items()])
            if self.good and m!=self.good[-1]+MINUTE:
                self.invalidate("non-contiguous confirmed profiles")
                return
            was_ready=len(self.good)==self.policy.warmup
            self.good.append(m)
            if not was_ready and len(self.good)==self.policy.warmup:
                reconcile_profiles(c,m)
            setting(c,"status","READY" if len(self.good)==self.policy.warmup else "WARMUP")
            refresh(c,"1")
def run(stop):
    cfg=json.loads(CFG.read_text(encoding="utf-8-sig"))
    policy=Policy(fee=D(cfg["fee"]),slip=D(cfg["slip"]),notional=D(cfg["notional"]))
    delay=1
    while not stop.is_set():
        heartbeat()
        ws=None
        try:
            with db(cfg) as c:
                if not c.execute("SELECT pg_try_advisory_lock(924301) AS ok").fetchone()["ok"]:
                    raise RuntimeError("another engine owns database")
                c.execute((ROOT/"schema.sql").read_text())
                gap(c,"startup/reconnect",policy)
                if cfg.get("telegram_token"):
                    from telegram_ui import start_once
                    start_once(cfg,stop)
                backfill(c,cfg,stop)
                if stop.is_set():break
                backfill(c,cfg,stop)
                if stop.is_set():break
                for tf in (*INTERVALS,"Y"):refresh(c,tf)
                ws=websocket.create_connection(cfg["ws"],timeout=5)
                ws.send(json.dumps({"op":"subscribe","args":["publicTrade.NOTUSDT","tickers.NOTUSDT",*["kline."+tf+".NOTUSDT" for tf in INTERVALS]]}))
                engine=Engine(c,policy);last=now();last_ping=0;last_trade=now()
                setting(c,"status","WARMUP")
                delay=1
                while not stop.is_set():
                    heartbeat()
                    if now()-last_ping>15000:ws.send(json.dumps({"op":"ping"}));last_ping=now()
                    try: msg=json.loads(ws.recv())
                    except websocket.WebSocketTimeoutException:msg={}
                    if msg:last=now()
                    if msg.get("success") is False:raise RuntimeError("subscription rejected")
                    if now()-last>30000 or now()-last_trade>90000:raise RuntimeError("stale market stream")
                    topic=msg.get("topic","")
                    with c.transaction():
                        if topic.startswith("publicTrade."):
                            for t in msg["data"]:
                                engine.tick(t)
                                if engine.requires_reconnect:break
                            last_trade=now()
                        elif topic.startswith("tickers."):
                            data=msg["data"]
                            if data.get("nextFundingTime"):engine.next_funding=int(data["nextFundingTime"])
                        elif topic.startswith("kline."):
                            for k in msg["data"]:engine.confirm(topic.split(".")[1],k)
                        engine.finalize()
                    if engine.requires_reconnect:
                        raise RuntimeError("market integrity recovery")
                gap(c,"service stop",policy)
        except Exception as e:
            LOG.error("engine recovery: %s",type(e).__name__)
            # Do not log DSNs or tokens. Close open simulation in a fresh transaction.
            try:
                with db(cfg) as c:
                    if c.execute("SELECT pg_try_advisory_lock(924301) AS ok").fetchone()["ok"]:gap(c,"stream/database failure",policy)
            except Exception:pass
            stop.wait(delay);delay=min(60,delay*2)
        finally:
            if ws:
                try:ws.close()
                except Exception:pass
if __name__=="__main__":
    from logging.handlers import RotatingFileHandler
    flag=os.environ.get("NOT_STOP")
    handlers=[logging.StreamHandler()]
    if flag:handlers.append(RotatingFileHandler(str(Path(flag).parent/"service.log"),maxBytes=5000000,backupCount=3))
    logging.basicConfig(level=logging.INFO,handlers=handlers)
    stop=threading.Event()
    if flag:
        def watch():
            while not stop.wait(.5):
                if Path(flag).exists():stop.set()
        threading.Thread(target=watch,daemon=True).start()
    try:run(stop)
    except KeyboardInterrupt:stop.set()
