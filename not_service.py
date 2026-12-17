"""Public-data only NOTUSDT paper simulator. Run from protected service directory."""
import json, logging, os, time, threading, shutil, re
from pathlib import Path
from decimal import Decimal as D
from datetime import datetime, timezone
from collections import deque
import requests
import websocket
import psycopg
from concurrent.futures import TimeoutError as FutureTimeout
from market_transport import BoundedReceiver,RestWorker,Cancelled
from orderbook import OrderBook,fill_quote,fill_qty,OutOfSync,Stale,InsufficientDepth
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from not_core import Policy, cluster, candidate, exit_trade, execution, net_return, settle_outage, replay_interval, cluster_features, indicators, untouched_extrema, target_bounds, MINUTE

ROOT=Path(__file__).resolve().parent
CFG=Path(os.environ.get("NOT_CONFIG",str(ROOT/"config.json")))
LOG=logging.getLogger("not")
INTERVALS=("1","3","5","15","30","60","120","240","360","720","D","W","M")
PERIODS=(9,20,50,100,200)
HOUR=3600000;DAY=86400000
REPLAY_LIMIT=7*DAY      # longest outage a position is replayed through with exchange 1m OHLC
MAX_JUMP=D("0.2")       # consecutive trades further apart are treated as corrupt data

def now(): return time.time_ns()//1000000
_last_beat=0
def heartbeat():
    global _last_beat
    # The watchdog must reflect the market loop, not a healthy maintenance thread.
    if threading.current_thread() is not threading.main_thread():return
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
def finite(x):
    v=D(str(x))
    if not v.is_finite():raise ValueError("non-finite number")
    return v
def ohlcv(row):
    """Validated exchange candle [start,o,h,l,c,v]; raises ValueError on malformed or inconsistent data."""
    try:
        t=int(row[0]);o,h,l,c,v=(finite(x) for x in row[1:6])
    except (KeyError,IndexError,TypeError,ValueError,ArithmeticError) as e:
        raise ValueError("malformed candle") from e
    if not (0<l<=min(o,c) and max(o,c)<=h and v>=0):raise ValueError("inconsistent candle")
    return [t,o,h,l,c,v]
def rest(cfg,path,**params):
    params.update(category="linear",symbol="NOTUSDT")
    for attempt in range(5):
        if cfg.get("_cancel") is not None and cfg["_cancel"].is_set():raise Cancelled("REST cancelled")
        heartbeat()
        try:
            r=requests.get(cfg["rest"]+"/v5/market/"+path,params=params,timeout=(5,15))
            r.raise_for_status()
            j=r.json()
            if j.get("retCode")!=0: raise RuntimeError("Bybit retCode "+str(j.get("retCode")))
            result=j["result"]
            if not isinstance(result,dict):raise ValueError("Bybit result is not an object")
            return result
        except (requests.RequestException,RuntimeError,ValueError,KeyError,TypeError):
            if attempt==4: raise
            cancel=cfg.get("_cancel")
            if cancel is not None:
                if cancel.wait(2**attempt):raise Cancelled("REST retry cancelled")
            else:time.sleep(2**attempt)
def db(cfg): return psycopg.connect(cfg["dsn"],row_factory=dict_row,autocommit=True,options="-c statement_timeout=60000 -c lock_timeout=15000",keepalives_idle=30,keepalives_interval=10,keepalives_count=3)
def setting(c,k,v):
    c.execute("INSERT INTO settings VALUES (%s,%s) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(k,str(v)))
def quarantine_source(c,m,reason):
    c.execute("UPDATE minute_quality SET status='CANDLE_REVISED',detail=%s WHERE minute=%s",(reason,m))
    c.execute("UPDATE profiles SET state='UNKNOWN' WHERE minute=%s AND state<>'USED'",(m,))
    c.execute("UPDATE poc_research SET data_quality='SOURCE_REVISED' WHERE minute=%s",(m,))
    c.execute("UPDATE trades SET entry_quality='SOURCE_REVISED' WHERE source_minute=%s",(m,))
    c.execute("UPDATE trades SET entry_quality='ENTRY_MINUTE_MISMATCH' WHERE opened_ms>=%s AND opened_ms<%s AND entry_quality<>'SOURCE_REVISED'",(m,m+MINUTE))
    c.execute("UPDATE trades SET exit_quality='TICK_DATA_MISMATCH' WHERE closed_ms>=%s AND closed_ms<%s AND exit_quality='TICK_MODEL'",(m,m+MINUTE))
    LOG.warning("minute source revised m=%s",m)

def candle(c,tf,row):
    row=ohlcv(row)
    if tf=="1":
        q=c.execute("""SELECT b.o,b.h,b.l,b.c,b.v FROM candles b
                       JOIN minute_quality q ON q.minute=b.start_ms
                       WHERE b.tf='1' AND b.start_ms=%s AND q.status='MATCH'""",(row[0],)).fetchone()
        if q and [q[k] for k in ("o","h","l","c","v")]!=row[1:]:
            quarantine_source(c,row[0],"REST or candle revision after MATCH")
    c.execute("INSERT INTO candles VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(tf,start_ms) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v",(tf,*row))
def store_window(c,tf,pos,upper,rows):
    expected=set()
    t=pos
    while t<upper:
        expected.add(t);t=next_boundary(tf,t)
    actual={};conflicts=set()
    for row in rows:
        # A malformed or inconsistent row is not stored; it stays a tracked gap and is revisited.
        try:row=ohlcv(row)
        except ValueError:continue
        if row[0] in expected:
            if row[0] in actual and actual[row[0]]!=row:conflicts.add(row[0])
            actual[row[0]]=row
    for m in conflicts:actual.pop(m,None)
    if tf=="1":
        previous=c.execute("""SELECT b.start_ms,b.o,b.h,b.l,b.c,b.v FROM candles b
            JOIN minute_quality q ON q.minute=b.start_ms WHERE b.tf='1' AND b.start_ms>=%s AND b.start_ms<%s AND q.status='MATCH'""",(pos,upper)).fetchall()
        for prior in previous:
            m=prior["start_ms"]
            if m in conflicts or (m in actual and [prior[k] for k in ("o","h","l","c","v")]!=actual[m][1:]):
                quarantine_source(c,m,"historical REST revision or contradictory duplicate")
    if actual:
        # One PostgreSQL write per REST page, rather than up to 1000 round trips.
        cols=list(zip(*actual.values()))
        c.execute("""INSERT INTO candles(tf,start_ms,o,h,l,c,v)
            SELECT %s,u.* FROM unnest(%s::bigint[],%s::numeric[],%s::numeric[],%s::numeric[],%s::numeric[],%s::numeric[]) AS u
            ON CONFLICT(tf,start_ms) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v""",
            (tf,*[list(col) for col in cols]))
    missing=len(expected-actual.keys())
    if missing:
        c.execute("INSERT INTO history_gaps VALUES (%s,%s,%s,%s,%s) ON CONFLICT(tf,start_ms,end_ms) DO UPDATE SET missing_count=excluded.missing_count,checked_ms=excluded.checked_ms",(tf,pos,upper,missing,now()))
    else:
        c.execute("DELETE FROM history_gaps WHERE tf=%s AND start_ms=%s AND end_ms=%s",(tf,pos,upper))
    return missing
def backfill_tf(c,cfg,tf,stop=None,launch=None):
    """Forward paginated history for one interval from the durable cursor up to the last closed bar."""
    end=boundary(tf,now())
    saved=c.execute("SELECT next_ms FROM history_cursor WHERE tf=%s",(tf,)).fetchone()
    if saved:pos=saved["next_ms"]
    elif launch is not None:pos=boundary(tf,launch)
    else:return
    while pos<end and not (stop and stop.is_set()):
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
def backfill(c,cfg,stop):
    info=rest(cfg,"instruments-info")["list"][0]
    if info["status"]!="Trading": raise RuntimeError("NOTUSDT not trading")
    launch=int(info["launchTime"])
    setting(c,"launch_ms",launch)
    for tf in INTERVALS:
        heartbeat()
        setting(c,"history_progress",tf)
        backfill_tf(c,cfg,tf,stop,launch)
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
    # No annual bar assembled across missing months. First launch year may be partial.
    current=datetime.fromtimestamp(now()/1000,timezone.utc).year
    launch=c.execute("SELECT value FROM settings WHERE key='launch_ms'").fetchone()
    launched=datetime.fromtimestamp(int(launch["value"])/1000,timezone.utc) if launch else None
    grouped={}
    for r in c.execute("SELECT start_ms,o,h,l,c,v FROM candles WHERE tf='M' ORDER BY start_ms"):
        d=datetime.fromtimestamp(r["start_ms"]/1000,timezone.utc)
        if d.year<current:grouped.setdefault(d.year,[]).append((d.month,r))
    with c.transaction():
        valid=[]
        for year,items in grouped.items():
            first=launched.month if launched and year==launched.year else 1
            if [m for m,_ in items]!=list(range(first,13)):continue
            rows=[r for _,r in items];start=int(datetime(year,1,1,tzinfo=timezone.utc).timestamp()*1000)
            candle(c,"Y",[start,rows[0]["o"],max(r["h"] for r in rows),min(r["l"] for r in rows),rows[-1]["c"],sum(r["v"] for r in rows)])
            valid.append(start)
        c.execute("DELETE FROM candles WHERE tf='Y' AND NOT (start_ms=ANY(%s::bigint[]))",(valid,))

def audit_rollup(c,tf,start):
    """Compare native closed candle to a complete 1m aggregation. Never invent missing ticks."""
    if tf not in INTERVALS or tf=="1":return
    end=next_boundary(tf,start)
    if end>now():return
    native=c.execute("SELECT o,h,l,c,v FROM candles WHERE tf=%s AND start_ms=%s",(tf,start)).fetchone()
    if not native:return
    # Fixed aligned minutes, unique PK, count + extrema ensure contiguous coverage.
    row=c.execute("""SELECT count(*) n,min(start_ms) lo_ms,max(start_ms) hi_ms,
        (SELECT o FROM candles WHERE tf='1' AND start_ms=%s) o,max(h) h,min(l) l,
        (SELECT c FROM candles WHERE tf='1' AND start_ms=%s) c,sum(v) v
        FROM candles WHERE tf='1' AND start_ms>=%s AND start_ms<%s AND start_ms%%60000=0""",(start,end-MINUTE,start,end)).fetchone()
    expected=(end-start)//MINUTE
    complete=row["n"]==expected and row["lo_ms"]==start and row["hi_ms"]==end-MINUTE
    data={k:str(row[k]) if row[k] is not None else None for k in ("o","h","l","c","v")}
    status="INCOMPLETE" if not complete else "MATCH" if all(row[k]==native[k] for k in data) else "MISMATCH"
    c.execute("""INSERT INTO rollup_audit VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(tf,start_ms)
        DO UPDATE SET expected_minutes=excluded.expected_minutes,observed_minutes=excluded.observed_minutes,status=excluded.status,derived=excluded.derived,checked_ms=excluded.checked_ms""",
        (tf,start,expected,row["n"],status,Jsonb(data),now()))
    return status
def historical_funding(cfg,at):
    # Actual settled rate, exact settlement timestamp. Public mark OHLC open is a proxy, not exact execution.
    rates=rest(cfg,"funding/history",endTime=at,limit=1)["list"]
    exact=[finite(r["fundingRate"]) for r in rates if int(r["fundingRateTimestamp"])==at]
    bars=rest(cfg,"mark-price-kline",interval="1",start=boundary("1",at),end=boundary("1",at)+MINUTE-1,limit=1)["list"]
    marks=[finite(r[1]) for r in bars if int(r[0])==boundary("1",at)]
    if len(exact)!=1 or len(marks)!=1 or marks[0]<=0:raise RuntimeError("settled funding or mark proxy unavailable")
    return exact[0],marks[0]
def minute_klines(cfg,start,end):
    """Exchange 1m candles with start in [start,end], ascending, including the current partial one."""
    out={};pos=start
    while pos<=end:
        upper=min(end,pos+1000*MINUTE-1)
        for row in rest(cfg,"kline",interval="1",start=pos,end=upper,limit=1000)["list"]:
            try:row=ohlcv(row)
            except ValueError:continue
            if pos<=row[0]<=upper:out[row[0]]=row
        pos=upper+1
    return [out[k] for k in sorted(out)]
def refresh(c,tf):
    with c.transaction():_refresh(c,tf)
def _refresh(c,tf):
    rows=c.execute("SELECT start_ms,h,l,c FROM candles WHERE tf=%s ORDER BY start_ms",(tf,)).fetchall() if tf in ("60","D","W","M","Y") else list(reversed(c.execute("SELECT start_ms,h,l,c FROM candles WHERE tf=%s ORDER BY start_ms DESC LIMIT 2000",(tf,)).fetchall()))
    if not rows:
        c.execute("DELETE FROM analytics WHERE tf=%s",(tf,))
        c.execute("DELETE FROM levels WHERE tf=%s",(tf,))
        return
    # Avoid loading minute history into Python; EMA/SMA for latest 2000 closed bars is a documented approximation.
    old=c.execute("SELECT start_ms,data FROM analytics WHERE tf=%s",(tf,)).fetchone()
    # Do not silently compute a moving average across missing bars.
    def following(t):
        return next_boundary(tf,t) if tf!="Y" else int(datetime(datetime.fromtimestamp(t/1000,timezone.utc).year+1,1,1,tzinfo=timezone.utc).timestamp()*1000)
    suffix=len(rows)-1
    while suffix>0 and following(rows[suffix-1]["start_ms"])==rows[suffix]["start_ms"]:suffix-=1
    vals=indicators([r["c"] for r in rows[max(suffix,len(rows)-2000):]])
    data={str(k):[str(x) for x in v] for k,v in vals.items()}
    if old and old["start_ms"]!=rows[-1]["start_ms"] and following(old["start_ms"])!=rows[-1]["start_ms"]:old=None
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
    if old and old["start_ms"]==rows[-1]["start_ms"] and old["data"].get("ma")==data and old["data"].get("close")==str(rows[-1]["c"]):
        crosses=old["data"].get("sma_ema_cross",[]);pairs=old["data"].get("period_cross",[]);price_cross=old["data"].get("price_cross",[])
    info={"ma":data,"sma_ema_cross":crosses,"period_cross":pairs,"price_cross":price_cross,"close":str(rows[-1]["c"]),
          "contiguous_bars":len(rows)-suffix,"coverage":"GAPPED_SUFFIX" if suffix else "LOADED_CONTIGUOUS"}
    c.execute("INSERT INTO analytics VALUES (%s,%s,%s) ON CONFLICT(tf) DO UPDATE SET start_ms=excluded.start_ms,data=excluded.data",(tf,rows[-1]["start_ms"],Jsonb(info)))
    c.execute("INSERT INTO analytics_history VALUES (%s,%s,%s) ON CONFLICT(tf,start_ms) DO UPDATE SET data=excluded.data",(tf,rows[-1]["start_ms"],Jsonb(info)))
    if tf in ("60","D","W","M","Y"):
        c.execute("DELETE FROM levels WHERE tf=%s",(tf,))
        levels=untouched_extrema((r["start_ms"],r["h"],r["l"]) for r in rows[suffix:])
        with c.cursor() as cur:
            cur.executemany("INSERT INTO levels VALUES (%s,%s,%s,%s)",[(tf,*r) for r in levels])
        last=rows[-1]
        after=next_boundary(tf,last["start_ms"]) if tf!="Y" else int(datetime(datetime.fromtimestamp(last["start_ms"]/1000,timezone.utc).year+1,1,1,tzinfo=timezone.utc).timestamp()*1000)
        lowhigh=c.execute("SELECT min(l) AS lo,max(h) AS hi FROM candles WHERE tf='1' AND start_ms>=%s",(after,)).fetchone()
        recent=c.execute("SELECT min(p) AS lo,max(p) AS hi FROM ticks WHERE ts>=%s",(after,)).fetchone()
        values=[x for x in (last["c"],lowhigh["lo"],lowhigh["hi"],recent["lo"],recent["hi"]) if x is not None]
        if lowhigh["lo"] is not None or recent["lo"] is not None:
            c.execute("DELETE FROM levels WHERE tf=%s AND price BETWEEN %s AND %s",(tf,min(values),max(values)))
def frozen(trade):
    # The fee/slippage model is frozen at entry even if config has changed.
    return Policy(fee=trade["fee"],slip=trade["slip"])
def record(c,trade,result,ts):
    quality=result.get("quality","SYNTHETIC_STOP" if result["reason"]=="OUTAGE_STOP" else "TICK_MODEL")
    c.execute("UPDATE trades SET closed_ms=%s,exit=%s,reason=%s,gain=%s,funding=%s,unmonitored_ms=NULL,exit_quality=%s,funding_quality=%s WHERE id=%s AND closed_ms IS NULL",
              (ts,result["exit"],result["reason"],result["gain"],trade.get("funding") or 0,quality,trade.get("funding_quality","NONE"),trade["id"]))
    LOG.info("paper exit id=%s reason=%s quality=%s net=%s",trade["id"],result["reason"],quality,result["gain"])
    return result
def close(c,trade,price,ts,policy=None,outage=False):
    result=exit_trade(trade,price,frozen(trade),outage)
    return record(c,trade,result,ts) if result else None
def close_at(c,trade,price,ts,reason):
    """Unconditional modeled market exit at an observed price (funding guard)."""
    pol=frozen(trade);x=execution(price,trade["direction"],pol,False)
    g=net_return(trade["entry"],x,trade["direction"],pol.fee,trade.get("funding") or 0)
    return record(c,trade,dict(exit=x,reason=reason,gain=g),ts)
def gap(c,reason,policy=None):
    """Market observation lost. An open position is NOT closed here: it is marked unmonitored
    from the last processed trade and is replayed against exchange 1m OHLC on the next trade."""
    with c.transaction():
        checkpoint=c.execute("SELECT ts FROM market_checkpoint WHERE singleton=true").fetchone()
        last=checkpoint["ts"] if checkpoint else c.execute("SELECT max(ts) AS ts FROM ticks").fetchone()["ts"]
        c.execute("UPDATE trades SET unmonitored_ms=coalesce(unmonitored_ms,greatest(opened_ms,%s)) WHERE closed_ms IS NULL",(last,))
        start=boundary("1",min(last,now())) if last is not None else boundary("1",now())
        c.execute("UPDATE profiles SET state='SUSPENDED',suspended_ms=%s WHERE state='OPEN'",(start,))
        c.execute("INSERT INTO gaps(ts,reason) VALUES (%s,%s)",(now(),reason))
        # The research sample stops at observation loss. Trade targets can recover,
        # but their research trajectory must not falsely become complete.
        c.execute("UPDATE poc_research SET censored_ms=greatest(minute+60000,coalesce(last_observed_ms,minute+60000)),censor_reason='OBSERVATION_GAP' WHERE first_touch_ms IS NULL AND censored_ms IS NULL")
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
    def __init__(self,c,policy,klines=None,catch_up=None,funding_lookup=None):
        self.c=c;self.policy=policy;self.first=boundary("1",now())+MINUTE
        self.last=None;self.good=deque(maxlen=policy.warmup);self.pending={}
        self.watermark=0;self.next_funding=None;self.funding_rate=None;self.requires_reconnect=False
        self.segment_start=self.first;self.cvd=D(0)
        # klines(start,end) -> validated exchange 1m rows; catch_up(tf) -> REST fill from the history cursor.
        self.klines=klines;self.catch_up=catch_up;self.funding_lookup=funding_lookup
        self.book=OrderBook();self.book_enabled=False;self.book_report_at=0
    def invalidate(self,reason):
        LOG.warning("market data invalidated: %s",reason)
        gap(self.c,reason,self.policy)
        self.good.clear();self.pending.clear();self.first=boundary("1",now())+MINUTE
        self.last=None;self.watermark=0;self.requires_reconnect=True
        self.segment_start=self.first;self.cvd=D(0)
    def orderbook(self,msg):
        if not self.book_enabled:return
        try:
            self.book.apply(msg)
            if now()-self.book_report_at>=10000:
                self.book_report_at=now()
                setting(self.c,"orderbook",json.dumps({"at":self.book.ts,"spread_bps":str(self.book.spread_bps()),"imbalance":str(self.book.imbalance()),"synced":self.book.synced}))
        except (ValueError,TypeError,KeyError,ArithmeticError):
            self.book.reset()
            # A broken book cannot authorize a fill; primary fixed-cost model is unchanged.
            setting(self.c,"orderbook",json.dumps({"synced":False,"at":now()}))
    def book_quote(self,side,ts,fee,notional=None,qty=None):
        if not self.book_enabled:return {"status":"DISABLED"}
        if self.book.ts is None or self.book.ts>ts or now()-self.book.ts>1500:
            return {"status":"UNAVAILABLE_OR_STALE"}
        try:
            quote=fill_quote(self.book,side,notional,fee,now_ms=ts) if qty is None else fill_qty(self.book,side,qty,fee,now_ms=ts)
            return dict(status="DEPTH_PROXY",**{k:str(v) for k,v in quote.items()},spread_bps=str(self.book.spread_bps()))
        except (OutOfSync,Stale,InsufficientDepth,ValueError,ArithmeticError) as e:
            return {"status":type(e).__name__}
    def ticker(self,data):
        """Bybit tickers snapshot/delta. Implausible values are ignored, not trusted."""
        t=now()
        try:
            nft=data.get("nextFundingTime")
            if nft not in (None,"") and t-MINUTE<int(nft)<t+DAY:self.next_funding=int(nft)
            fr=data.get("fundingRate")
            if fr not in (None,"") and abs(finite(fr))<D("0.05"):self.funding_rate=finite(fr)
        except (TypeError,ValueError,ArithmeticError):
            LOG.warning("ignored malformed ticker update")
    def settle(self,trade,ts):
        """Replay the unmonitored interval of an open position through exchange 1m OHLC.
        Returns True when the position was closed. Without complete data it falls back to
        a modeled stop labelled OUTAGE_STOP; a REST failure propagates so the replay is retried."""
        c=self.c;pol=frozen(trade);since=trade["unmonitored_ms"]
        first=boundary("1",since);cur=boundary("1",ts)
        if self.klines and cur-first<=REPLAY_LIMIT:
            rows=self.klines(first,ts)
            if [r[0] for r in rows if r[0]<=cur]==list(range(first,cur+MINUTE,MINUTE)):
                result=replay_interval(trade,[r for r in rows if r[0]<=cur],pol,since,ts)
                if result is None:
                    c.execute("UPDATE trades SET unmonitored_ms=NULL WHERE id=%s",(trade["id"],))
                    LOG.info("open paper position survived unmonitored interval")
                    return False
                settled_at=min(max(result["ts"],since),ts)
                if trade.get("funding_at") and settled_at>=trade["funding_at"]:
                    trade=self.apply_funding(trade,result["exit"])
                    result["gain"]=net_return(trade["entry"],result["exit"],trade["direction"],pol.fee,trade.get("funding",D(0)))
                record(c,trade,result,settled_at)
                return True
        if trade.get("funding_at") and ts>=trade["funding_at"]:
            # Missing path means we cannot know whether the position survived settlement.
            trade=dict(trade,funding_quality="UNKNOWN_OUTAGE")
        record(c,trade,exit_trade(trade,trade["stop"],pol,True),ts)
        return True
    def apply_funding(self,trade,price):
        at=trade["funding_at"]
        if self.funding_lookup is None:
            if self.funding_rate is None:raise RuntimeError("funding not available")
            return dict(trade,funding=trade["direction"]*self.funding_rate*price,funding_quality="TICK_ESTIMATE")
        rate,mark=self.funding_lookup(at)
        amount=trade["direction"]*rate*mark
        self.c.execute("INSERT INTO funding_audit VALUES (%s,%s,%s,%s,'HISTORICAL_RATE_MARK_OPEN') ON CONFLICT DO NOTHING",(trade["id"],at,rate,mark))
        return dict(trade,funding=amount,funding_quality="HISTORICAL_RATE_MARK_PROXY")
    def manage(self,trade,p,ts):
        if trade["unmonitored_ms"] is not None and self.settle(trade,ts):return
        funding_at=trade["funding_at"]
        if not funding_at:
            close(self.c,trade,trade["stop"],ts,None,True);return
        if ts>=funding_at:
            trade=self.apply_funding(trade,p)
        result=close(self.c,trade,p,ts)
        if not result and ts>=funding_at-MINUTE:
            result=close_at(self.c,trade,p,ts,"FUNDING_GUARD")
        if result and self.book_enabled:
            entry=(trade.get("context") or {}).get("book_entry",{})
            if entry.get("status")=="DEPTH_PROXY":
                q=self.book_quote("Sell" if trade["direction"]==1 else "Buy",ts,trade["fee"],qty=D(entry["qty"]))
                if q.get("status")=="DEPTH_PROXY":
                    x=D(q["quote"]);e=D(entry["quote"])
                    q["round_trip_net_proxy"]=str((D(trade["direction"])*(x-e)-D(entry["fee"])-D(q["fee"])-D(entry["qty"])*(trade.get("funding") or 0))/e)
                self.c.execute("UPDATE trades SET context=context||%s WHERE id=%s",(Jsonb({"book_exit":q}),trade["id"]))
    def flag_minute(self,m):
        self.c.execute("UPDATE trades SET entry_quality='ENTRY_MINUTE_MISMATCH' WHERE opened_ms>=%s AND opened_ms<%s AND entry_quality<>'SOURCE_REVISED'",(m,m+MINUTE))
        self.c.execute("UPDATE trades SET exit_quality='TICK_DATA_MISMATCH' WHERE closed_ms>=%s AND closed_ms<%s AND exit_quality='TICK_MODEL'",(m,m+MINUTE))
    def reject(self,ident,ts,reason):
        self.c.execute("INSERT INTO rejected_ticks(received_ms,trade_id,event_ms,reason) VALUES (%s,%s,%s,%s)",(now(),ident,ts,reason))
        self.invalidate(reason)
    def tick(self,t):
        c=self.c
        try:
            ident=t["i"];ts=int(t["T"]);p=finite(t["p"]);q=finite(t["v"]);side=t["S"]
        except (KeyError,TypeError,ValueError,ArithmeticError) as e:
            raise ValueError("Malformed trade") from e
        if not (isinstance(ident,(str,int)) and not isinstance(ident,bool) and str(ident) and len(str(ident))<=128 and p>0 and q>0 and side in ("Buy","Sell") and t.get("s","NOTUSDT")=="NOTUSDT"):raise ValueError("Malformed trade")
        ident=str(ident)
        m=boundary("1",ts)
        if now()-ts>30000 or ts-now()>5000 or ts<self.watermark or (self.good and m<=self.good[-1]) or (self.last is not None and abs(p/self.last-1)>MAX_JUMP):
            if c.execute("SELECT 1 FROM ticks WHERE id=%s",(ident,)).fetchone():return
        if now()-ts>30000 or ts-now()>5000:
            if now()-ts>30000 and c.execute("SELECT 1 FROM minute_quality WHERE minute=%s AND status='MATCH'",(m,)).fetchone():
                quarantine_source(c,m,"late previously unseen trade")
            self.reject(ident,ts,"stale trade or local clock skew")
            return
        if ts<self.watermark or (self.good and m<=self.good[-1]):
            # A finalized profile was built without this trade. A traded (USED) profile keeps its state.
            c.execute("UPDATE profiles SET state='UNKNOWN' WHERE minute=%s AND state<>'USED'",(m,))
            c.execute("UPDATE trades SET entry_quality='SOURCE_REVISED' WHERE source_minute=%s",(m,))
            self.flag_minute(m)
            c.execute("UPDATE poc_research SET data_quality='SOURCE_REVISED' WHERE minute=%s",(m,))
            c.execute("UPDATE minute_quality SET status='LATE_TICK',detail='late public trade after finalization' WHERE minute=%s",(m,))
            older=m<boundary("1",self.watermark)
            self.reject(ident,ts,"late tick after observed market decision")
            if older:
                c.execute("UPDATE profiles SET state='UNKNOWN' WHERE state='SUSPENDED'")
            return
        if self.good and ts>=self.good[-1]+3*MINUTE:
            self.reject(ident,ts,"missing minute confirmation")
            return
        if self.last is not None and abs(p/self.last-1)>MAX_JUMP:
            self.reject(ident,ts,"implausible price jump")
            return
        seq=t.get("seq")
        if seq is not None and (isinstance(seq,bool) or not str(seq).isdigit() or int(seq)>=2**63):
            self.reject(ident,ts,"invalid cross sequence");return
        if any(t.get(k) is not None and not isinstance(t[k],bool) for k in ("BT","RPI")):
            self.reject(ident,ts,"invalid execution flags");return
        row=c.execute("INSERT INTO ticks(id,ts,p,q,side,seq,block_trade,rpi) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING id",(ident,ts,p,q,side,int(seq) if seq is not None else None,t.get("BT"),t.get("RPI"))).fetchone()
        if not row:return
        c.execute("INSERT INTO market_checkpoint VALUES (true,%s,%s,%s) ON CONFLICT(singleton) DO UPDATE SET ts=excluded.ts,trade_id=excluded.trade_id,price=excluded.price WHERE market_checkpoint.ts<=excluded.ts",(ts,ident,p))
        prev=self.last if self.last is not None else p
        moved=self.last is None or p!=self.last
        self.last=p;self.watermark=ts
        if moved:
            # An unchanged price cannot touch anything the previous trade did not already touch.
            c.execute("UPDATE profiles SET state='TOUCHED',touched_ms=%s WHERE state='OPEN' AND minute+60000<=%s AND delta_poc BETWEEN %s AND %s",(ts,ts,min(prev,p),max(prev,p)))
            c.execute("DELETE FROM levels WHERE price BETWEEN %s AND %s",(min(prev,p),max(prev,p)))
            c.execute("""UPDATE poc_research SET first_touch_ms=%s,touch_quality='TICK_CROSS',
                       max_toward=greatest(max_toward,abs(target-reference_close)/reference_close),last_observed_ms=%s
                       WHERE first_touch_ms IS NULL AND censored_ms IS NULL AND minute+60000<=%s AND target BETWEEN %s AND %s""",(ts,ts,ts,min(prev,p),max(prev,p)))
        trade=c.execute("SELECT * FROM trades WHERE closed_ms IS NULL FOR UPDATE").fetchone()
        if trade:
            self.manage(trade,p,ts)
            return
        if len(self.good)<self.policy.warmup or now()-ts>5000:return
        if not self.next_funding or self.next_funding-ts<120000:return
        if c.execute("SELECT 1 FROM settings WHERE key IN ('paused','disk_guard') AND value='true' LIMIT 1").fetchone():return
        short_bound,long_bound=target_bounds(p,self.policy)
        # Signals originate ONLY in closed, matched 1m clusters. Higher TFs are context.
        source=" FROM profiles p JOIN minute_quality q USING(minute) JOIN candles b ON b.tf='1' AND b.start_ms=p.minute WHERE p.state='OPEN' AND q.status='MATCH' AND p.minute+60000<=%s "
        short=c.execute("SELECT p.minute,p.delta_poc"+source+"AND p.delta_poc<=%s ORDER BY p.delta_poc DESC,p.minute DESC LIMIT 1",(ts,short_bound)).fetchone()
        long=c.execute("SELECT p.minute,p.delta_poc"+source+"AND p.delta_poc>=%s ORDER BY p.delta_poc ASC,p.minute DESC LIMIT 1",(ts,long_bound)).fetchone()
        for level in sorted((x for x in (short,long) if x),key=lambda x:(abs(x["delta_poc"]-p),-x["minute"])):
            signal=candidate(p,level["delta_poc"],self.policy)
            if not signal:continue
            context={r["tf"]:r["data"] for r in c.execute("SELECT tf,data FROM analytics")}
            context["cluster"]={k:str(v) for k,v in c.execute("SELECT delta,buy,sell,volume_poc FROM profiles WHERE minute=%s",(level["minute"],)).fetchone().items()}
            nearest=c.execute("SELECT tf,kind,price FROM levels ORDER BY abs(price-%s) LIMIT 10",(p,)).fetchall()
            context["nearest_levels"]=[{k:str(v) for k,v in r.items()} for r in nearest]
            context["signal_timeframe"]="1"
            context["funding_rate"]=str(self.funding_rate) if self.funding_rate is not None else None
            context["book_entry"]=self.book_quote("Buy" if signal["direction"]==1 else "Sell",ts,self.policy.fee,notional=self.policy.notional)
            c.execute("INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip,funding_at,context,entry_quality) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",(level["minute"],ts,signal["direction"],signal["entry"],signal["target"],signal["stop"],signal["potential"],self.policy.notional,self.policy.fee,self.policy.slip,self.next_funding,Jsonb(context),"MATCH_AT_ENTRY"))
            c.execute("UPDATE profiles SET state='USED' WHERE minute=%s",(level["minute"],))
            LOG.info("paper entry tf=1 source=%s dir=%s entry=%s target=%s potential=%s",level["minute"],signal["direction"],signal["entry"],signal["target"],signal["potential"])
            break
    def confirm(self,tf,k):
        if k.get("confirm") is not True:return
        row=ohlcv([k["start"],k["open"],k["high"],k["low"],k["close"],k["volume"]])
        m=row[0]
        if tf not in INTERVALS or boundary(tf,m)!=m or next_boundary(tf,m)>now()+5000:raise ValueError("kline start/end not on a closed interval")
        if tf=="1":
            prior=self.pending.get(m)
            verified=self.c.execute("SELECT status FROM minute_quality WHERE minute=%s",(m,)).fetchone()
            if prior or verified:
                existing=self.c.execute("SELECT o,h,l,c,v FROM candles WHERE tf='1' AND start_ms=%s",(m,)).fetchone()
                if existing and [existing[k0] for k0 in ("o","h","l","c","v")]==row[1:]:return
                self.flag_minute(m)
                self.c.execute("UPDATE trades SET entry_quality='SOURCE_REVISED' WHERE source_minute=%s",(m,))
                self.c.execute("UPDATE profiles SET state='UNKNOWN' WHERE minute=%s AND state<>'USED'",(m,))
                self.c.execute("UPDATE poc_research SET data_quality='SOURCE_REVISED' WHERE minute=%s",(m,))
                self.c.execute("UPDATE minute_quality SET status='CANDLE_REVISED' WHERE minute=%s",(m,))
                self.invalidate("conflicting confirmed minute");return
        candle(self.c,tf,row)
        self.c.execute("UPDATE history_cursor SET next_ms=%s WHERE tf=%s AND next_ms=%s",(next_boundary(tf,m),tf,m))
        if tf=="1":
            self.pending[m]=(row,now()+3000)
            for higher in INTERVALS[1:10]:
                higher_start=boundary(higher,m)
                if next_boundary(higher,higher_start)==m+MINUTE:audit_rollup(self.c,higher,higher_start)
        elif tf in ("3","5","15","30","60","120","240","360","720","D","W","M"):
            # Avoid long monthly/day aggregation in the live transaction.
            if tf not in ("D","W","M"):audit_rollup(self.c,tf,m)
        refresh(self.c,tf)
        if tf=="M":
            annual(self.c)
            refresh(self.c,"Y")
    def finalize(self,through_ms=None):
        c=self.c
        for m,(k,due) in sorted(list(self.pending.items())):
            if (now() if through_ms is None else through_ms)<due:continue
            del self.pending[m]
            if m<self.first:continue
            if c.execute("SELECT 1 FROM profiles WHERE minute=%s",(m,)).fetchone():continue
            _,o,high,low,close_,volume=k
            rows=c.execute("SELECT p,q,side,block_trade,rpi FROM ticks WHERE ts>=%s AND ts<%s ORDER BY ts,id",(m,m+MINUTE)).fetchall()
            values=[(r["p"],r["q"],r["side"]) for r in rows]
            profile=cluster(values)
            observed=sum((r["q"] for r in rows),D(0))
            block=sum((r["q"] for r in rows if r["block_trade"]),D(0))
            rpi=sum((r["q"] for r in rows if r["rpi"]),D(0))
            valid=(profile is None and volume==0) or (profile is not None and observed==volume and min(profile["bins"])==low and max(profile["bins"])==high)
            c.execute("INSERT INTO minute_quality VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(minute) DO UPDATE SET status=excluded.status,expected_volume=excluded.expected_volume,observed_volume=excluded.observed_volume,block_volume=excluded.block_volume,rpi_volume=excluded.rpi_volume,trade_count=excluded.trade_count,detail=excluded.detail",(m,"MATCH" if valid else "MISMATCH",volume,observed,block,rpi,len(rows),"strict all-trade volume and range"))
            if profile is None and volume==0:
                c.execute("INSERT INTO minute_features VALUES (%s,%s,0,%s,%s) ON CONFLICT(minute) DO NOTHING",(m,Jsonb({"trade_count":0}),self.cvd,self.segment_start))
            elif (not profile or profile["buy"]+profile["sell"]!=volume or
                min(profile["bins"])!=low or max(profile["bins"])!=high):
                # Volume agreement is necessary but not a proof of tick completeness.
                self.flag_minute(m)
                self.invalidate("minute volume or price range mismatch");return
            else:
                target=profile["delta_poc"]
                later=c.execute("SELECT min(p) AS lo,max(p) AS hi FROM ticks WHERE ts>=%s",(m+MINUTE,)).fetchone()
                lo=min(close_,later["lo"]) if later["lo"] is not None else close_
                hi=max(close_,later["hi"]) if later["hi"] is not None else close_
                state="TOUCHED" if later["lo"] is not None and lo<=target<=hi else "OPEN"
                # An equal candle close is not an eligible naked level: next tick would touch it.
                if target==close_:state="TOUCHED"
                if profile["delta_at_poc"]==0:state="UNKNOWN"
                feat=cluster_features(profile,values)
                prevfeat=c.execute("SELECT data FROM minute_features WHERE minute=%s",(m-MINUTE,)).fetchone()
                if prevfeat and prevfeat["data"].get("delta_poc") is not None:
                    feat["poc_migration"]=str(target-D(prevfeat["data"]["delta_poc"]))
                feat["delta_poc"]=str(target);feat["volume_poc"]=str(profile["volume_poc"])
                feat["block_volume"]=str(block);feat["rpi_volume"]=str(rpi)
                tr=c.execute("SELECT h,l,c FROM candles WHERE tf='1' AND start_ms<=%s ORDER BY start_ms DESC LIMIT 15",(m,)).fetchall()
                if len(tr)==15:
                    ranges=[max(tr[i]["h"]-tr[i]["l"],abs(tr[i]["h"]-tr[i+1]["c"]),abs(tr[i]["l"]-tr[i+1]["c"])) for i in range(14)]
                    feat["atr14_simple"]=str(sum(ranges,D(0))/14)
                delta=profile["buy"]-profile["sell"];self.cvd+=delta
                c.execute("INSERT INTO minute_features VALUES (%s,%s,%s,%s,%s) ON CONFLICT(minute) DO NOTHING",(m,Jsonb(feat),delta,self.cvd,self.segment_start))
                # Reference, not a copy: analytics_history keeps the data under (tf,start_ms).
                context={"analytics_asof":{r["tf"]:r["start_ms"] for r in c.execute("SELECT tf,start_ms FROM analytics")}}
                if target!=close_ and profile["delta_at_poc"]!=0:
                    touched=state=="TOUCHED"
                    c.execute("""INSERT INTO poc_research(minute,target,reference_close,signed_delta,volume,features,first_touch_ms,touch_quality,max_toward,last_observed_ms,initial_context)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(minute) DO NOTHING""",
                        (m,target,close_,profile["delta_at_poc"],volume,Jsonb(feat),m+MINUTE if touched else None,"PRE_FINALIZATION_INTERVAL" if touched else None,
                         abs(target-close_)/close_ if touched else D(0),m+MINUTE,Jsonb(context)))
                c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (%s,%s,%s,%s,%s,%s,%s)",(m,profile["volume_poc"],target,profile["delta_at_poc"],profile["buy"],profile["sell"],state))
                with c.cursor() as cur:
                    cur.executemany("INSERT INTO clusters VALUES (%s,%s,%s,%s)",[(m,p,*vol) for p,vol in profile["bins"].items()])
            # Update excursion once per verified minute, not once per tick.
            # Bounds are minute-resolution; a touch in this minute is excluded from excursion updates.
            c.execute("""UPDATE poc_research SET
               max_toward=greatest(max_toward,least(abs(target-reference_close)/reference_close,
                 CASE WHEN target>reference_close THEN (%s-reference_close)/reference_close ELSE (reference_close-%s)/reference_close END)),
               max_away=greatest(max_away,CASE WHEN target>reference_close THEN (reference_close-%s)/reference_close ELSE (%s-reference_close)/reference_close END),
               last_observed_ms=%s
               WHERE first_touch_ms IS NULL AND censored_ms IS NULL AND minute<%s""",(high,low,low,high,m+MINUTE,m))
            if self.good and m!=self.good[-1]+MINUTE:
                self.invalidate("non-contiguous confirmed profiles")
                return
            was_ready=len(self.good)==self.policy.warmup
            self.good.append(m)
            if not was_ready and len(self.good)==self.policy.warmup:
                # Close the race between the last backfill page and the first live confirmation.
                if self.catch_up:self.catch_up("1")
                reconcile_profiles(c,m)
            setting(c,"status","READY" if len(self.good)==self.policy.warmup else "WARMUP")
RETENTION={"tick_retention_hours":24,"cluster_retention_days":7,"profile_retention_days":7,"gap_retention_days":90,
           "fast_analytics_retention_days":90,"audit_retention_days":90,"hourly_snapshot_days":30}
def system_health(c,cfg):
    # Local service volume only; PostgreSQL may live on a different physical volume.
    location=CFG.parent if CFG.parent.exists() else ROOT
    disk=shutil.disk_usage(location)
    min_bytes=int(float(cfg.get("min_local_disk_gb",1))*1024**3)
    if min_bytes<0:raise ValueError("min_local_disk_gb must be nonnegative")
    low=disk.free<min_bytes
    size=c.execute("SELECT pg_database_size(current_database()) AS n").fetchone()["n"]
    data={"at":now(),"local_free_bytes":disk.free,"local_total_bytes":disk.total,"db_bytes":size,"local_disk_low":low}
    with c.transaction():
        setting(c,"system_health",json.dumps(data))
        setting(c,"disk_guard","true" if low else "false")
    return data
def cleanup(c,cfg,stop=None,batch=20000):
    """Bounded-batch removal of material nothing reads any more:
    raw trades (1m candles and profiles keep the result), per-price clusters and
    TOUCHED/UNKNOWN profiles of old minutes, old recovery events. Never removes
    candles, OPEN/SUSPENDED/USED profiles or anything referenced by a trade."""
    r={k:float(cfg.get(k,v)) for k,v in RETENTION.items()}
    t=now()
    jobs=(("ticks","DELETE FROM ticks WHERE (id,ts) IN (SELECT id,ts FROM ticks WHERE ts<%s LIMIT %s)",
           t-int(max(2,r["tick_retention_hours"])*HOUR)),
          ("clusters","DELETE FROM clusters WHERE ctid IN (SELECT ctid FROM clusters k WHERE minute<%s AND NOT EXISTS (SELECT 1 FROM trades x WHERE x.source_minute=k.minute) LIMIT %s)",
           t-int(max(1,r["cluster_retention_days"])*DAY)),
          ("profiles","DELETE FROM profiles WHERE ctid IN (SELECT ctid FROM profiles k WHERE minute<%s AND state IN ('TOUCHED','UNKNOWN') AND NOT EXISTS (SELECT 1 FROM trades x WHERE x.source_minute=k.minute) LIMIT %s)",
           t-int(max(1,r["profile_retention_days"])*DAY)),
          ("gaps","DELETE FROM gaps WHERE ctid IN (SELECT ctid FROM gaps WHERE ts<%s LIMIT %s)",
           t-int(max(7,r["gap_retention_days"])*DAY)))
    removed={}
    # Diagnostics that grow every minute. Kept: candles, minute_features, poc_research,
    # minute_quality (entry trigger reads it), slow-timeframe analytics and every trade.
    extra=(("analytics_history","DELETE FROM analytics_history WHERE (tf,start_ms) IN (SELECT tf,start_ms FROM analytics_history WHERE tf IN ('1','3','5','15','30') AND start_ms<%s LIMIT %s)",
            t-int(max(30,r["fast_analytics_retention_days"])*DAY)),
           ("rollup_audit","DELETE FROM rollup_audit WHERE (tf,start_ms) IN (SELECT tf,start_ms FROM rollup_audit WHERE tf IN ('3','5','15','30','60','120','240','360','720') AND start_ms<%s LIMIT %s)",
            t-int(max(30,r["audit_retention_days"])*DAY)),
           # Old hourly snapshots thin out to the last one of each UTC day; nothing newer is touched.
           ("report_snapshots","""DELETE FROM report_snapshots WHERE (kind,asof_ms) IN (SELECT kind,asof_ms FROM report_snapshots r WHERE asof_ms<%s
              AND EXISTS (SELECT 1 FROM report_snapshots e WHERE e.kind=r.kind AND e.asof_ms/86400000=r.asof_ms/86400000 AND e.asof_ms>r.asof_ms) LIMIT %s)""",
            t-int(max(7,r["hourly_snapshot_days"])*DAY)))
    for name,sql,before in extra:
        n=0
        while not (stop and stop.is_set()):
            k=c.execute(sql,(before,batch)).rowcount;n+=k
            if k<batch:break
            time.sleep(.05)
        removed[name]=n
    # Audit rejection history is bounded independently of raw ticks.
    c.execute("DELETE FROM rejected_ticks WHERE received_ms<%s",(t-90*DAY,))
    # Seven-day research horizon; censor rather than count as a failed touch.
    c.execute("UPDATE poc_research SET censored_ms=greatest(minute+60000,coalesce(last_observed_ms,minute+60000)),censor_reason='HORIZON' WHERE first_touch_ms IS NULL AND censored_ms IS NULL AND minute<%s",(t-7*DAY,))
    for name,sql,before in jobs:
        n=0
        if name=="ticks":
            from storage_health import is_partitioned,ensure_partitions,drop_partitions_before
            if is_partitioned(c):
                # Prepare ahead, drop only fully expired days and keep dedup metadata
                # transactionally aligned with surviving rows, including DEFAULT.
                with c.transaction():
                    ensure_partitions(c,t,days_ahead=7)
                    dropped=drop_partitions_before(c,before)
                    # The default partition is not dropped. Delete expired fallback
                    # rows using globally unique identity and their actual timestamp.
                    stale=c.execute("DELETE FROM ticks_default WHERE (id,ts) IN (SELECT id,ts FROM ticks_default WHERE ts<%s LIMIT %s) RETURNING id,ts",(before,batch)).fetchall()
                    if stale:
                        with c.cursor() as cur:cur.executemany("DELETE FROM tick_ids WHERE id=%s AND ts=%s",[(r["id"],r["ts"]) for r in stale])
                removed[name]=len(stale)
                setting(c,"partition_cleanup",json.dumps({"at":t,"dropped":dropped}))
                continue
        while not (stop and stop.is_set()):
            k=c.execute(sql,(before,batch)).rowcount
            n+=k
            if k<batch:break
            time.sleep(.05)   # yield I/O to the live engine between batches
        removed[name]=n
    setting(c,"cleanup",json.dumps(dict(removed,at=t)))
    return removed
_janitor=False
_report_worker=False
def start_reports(cfg,stop):
    global _report_worker
    if _report_worker:return
    _report_worker=True
    def loop():
        from report_store import persist,persist_research
        while not stop.is_set():
            try:
                with db(cfg) as c:
                    persist(c,cfg,now())
                    persist_research(c,cfg,now())
            except Exception as e:LOG.warning("report snapshot failed: %s",safe(e,cfg))
            if stop.wait(600):break
    threading.Thread(target=loop,daemon=True,name="reports").start()

def repair_history(c,cfg,stop,limit=5):
    """Retry tracked historical windows without reconnect or network I/O in a transaction.
    Do not overwrite any previously stored candle: the operation only fills holes."""
    repaired=0
    windows=c.execute("SELECT tf,start_ms,end_ms FROM history_gaps ORDER BY checked_ms LIMIT %s",(limit,)).fetchall()
    for r in windows:
        if stop.is_set():break
        tf,start,end=r["tf"],r["start_ms"],r["end_ms"]
        if tf not in INTERVALS or end>boundary(tf,now()):continue
        rows=rest(cfg,"kline",interval=tf,start=start,end=end-1,limit=1000)["list"]
        expected=set();m=start
        while m<end:expected.add(m);m=next_boundary(tf,m)
        with c.transaction():
            for row in rows:
                try:row=ohlcv(row)
                except ValueError:continue
                if row[0] in expected:
                    repaired+=c.execute("INSERT INTO candles VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",(tf,*row)).rowcount
            existing={r["start_ms"] for r in c.execute("SELECT start_ms FROM candles WHERE tf=%s AND start_ms>=%s AND start_ms<%s",(tf,start,end))}
            missing=len(expected-existing)
            if missing:
                c.execute("UPDATE history_gaps SET missing_count=%s,checked_ms=%s WHERE tf=%s AND start_ms=%s AND end_ms=%s",(missing,now(),tf,start,end))
            else:
                c.execute("DELETE FROM history_gaps WHERE tf=%s AND start_ms=%s AND end_ms=%s",(tf,start,end))
        stop.wait(.12)
    setting(c,"history_repair",json.dumps({"at":now(),"inserted":repaired}))
    return repaired
def start_janitor(cfg,stop,interval=600):
    global _janitor
    if _janitor:return
    _janitor=True
    def loop():
        wait=60
        while not stop.wait(wait):
            wait=interval
            try:
                with db(cfg) as c:
                    system_health(c,cfg)
                    removed=cleanup(c,cfg,stop)
                if any(removed.values()):LOG.info("cleanup removed %s",removed)
                with db(cfg) as c:
                    repair_history(c,cfg,stop)
                    for tf in INTERVALS[1:]:
                        if stop.is_set():break
                        r=c.execute("SELECT max(start_ms) AS m FROM candles WHERE tf=%s",(tf,)).fetchone()
                        if r and r["m"] is not None:audit_rollup(c,tf,r["m"])
            except Exception as e:
                LOG.warning("cleanup failed: %s",safe(e,cfg))
    threading.Thread(target=loop,daemon=True,name="cleanup").start()
def safe(e,cfg):
    """Exception text for logs without secrets from the configuration."""
    text=type(e).__name__+": "+str(e)
    for key in ("telegram_token","dsn"):
        if cfg.get(key) and len(str(cfg[key]))>=8:text=text.replace(str(cfg[key]),"***")
    text=re.sub(r"(?i)(/bot)[0-9]+:[A-Za-z0-9_-]+",r"\1***",text)
    text=re.sub(r"(?i)(postgres(?:ql)?://)[^\s/]+@",r"\1***@",text)
    if "password" in text.lower():text=type(e).__name__
    return text[:400]
def clock_check(cfg,timeout=5):
    """One unretried request: local clock vs Bybit server time (RTT midpoint).
    Trades are accepted only within -5 s/+30 s of the local clock, so skew matters."""
    if not cfg.get("rest"):return None
    try:
        t0=time.time_ns()//1000000
        r=requests.get(cfg["rest"]+"/v5/market/time",timeout=(timeout,timeout));r.raise_for_status()
        t1=time.time_ns()//1000000
        res=r.json()["result"];server=int(res["timeNano"])//1000000 if res.get("timeNano") else int(res["timeSecond"])*1000
        data={"at":t1,"skew_ms":(t0+t1)//2-server,"rtt_ms":t1-t0}
    except Exception as e:
        data={"at":time.time_ns()//1000000,"error":type(e).__name__}
    if abs(data.get("skew_ms",0))>2000:
        LOG.error("local clock differs from Bybit by %s ms; enable Windows time synchronisation",data["skew_ms"])
    return data
class Redact(logging.Filter):
    """Last line of defence: no bot token or DSN password reaches a log file."""
    def __init__(self,cfg=None):
        super().__init__();self.secrets=[str(v) for k,v in (cfg or {}).items() if k in ("telegram_token","dsn") and v and len(str(v))>=8]
        m=re.search(r"password=(\S+)",str((cfg or {}).get("dsn","")))
        if m:self.secrets.append(m.group(1))
    def filter(self,record):
        text=record.getMessage();clean=text
        for s in self.secrets:clean=clean.replace(s,"***")
        clean=re.sub(r"(?i)(bot)[0-9]{5,}:[A-Za-z0-9_-]{20,}",r"\1***",clean)
        clean=re.sub(r"(?i)(postgres(?:ql)?://)[^\s/]+@",r"\1***@",clean)
        clean=re.sub(r"(?i)(password=)\S+",r"\1***",clean)
        if clean!=text:record.msg=clean;record.args=()
        return True
def setup_logging(flag=None,cfg=None):
    from logging.handlers import RotatingFileHandler
    handlers=[logging.StreamHandler()]
    if flag:handlers.append(RotatingFileHandler(str(Path(flag).parent/"service.log"),maxBytes=5000000,backupCount=5,encoding="utf-8"))
    fmt=logging.Formatter("%(asctime)s.%(msecs)03dZ %(levelname)s %(threadName)s %(message)s","%Y-%m-%d %H:%M:%S")
    fmt.converter=time.gmtime
    for h in handlers:h.setFormatter(fmt);h.addFilter(Redact(cfg))
    logging.basicConfig(level=logging.INFO,handlers=handlers,force=True)
    # Third-party request logs may contain full URLs (the Telegram URL carries the token).
    for name in ("urllib3","requests","websocket"):logging.getLogger(name).setLevel(logging.WARNING)
def await_rest(worker,receiver,stop,fn,*args):
    """Wait outside SQL transactions. Socket receive/ping continue; overflow or
    receiver death aborts the recovery. A delayed frame is never treated as fresh."""
    future=worker.submit(fn,*args)
    while True:
        heartbeat()
        if stop.is_set():future.cancel();raise Cancelled("service stopping")
        if receiver.overflow or receiver.error is not None:
            future.cancel();raise RuntimeError("market receiver failed during REST")
        try:return future.result(timeout=.25)
        except FutureTimeout:continue

def prepare_recovery(c,engine,msg,cfg,worker,receiver,stop):
    # Pre-fetch immutable replay/funding inputs before the market transaction.
    # The advisory lock makes this the only position writer.
    if not msg.get("topic","").startswith("publicTrade."):return
    trade=c.execute("SELECT * FROM trades WHERE closed_ms IS NULL").fetchone()
    if not trade:return
    events=[]
    for t in msg.get("data",[]):
        try:
            ts=int(t["T"]);ident=t["i"]
            if not isinstance(ident,(str,int)) or isinstance(ident,bool):continue
            if now()-ts>30000 or ts-now()>5000:continue
            events.append((str(ident),ts))
        except (KeyError,TypeError,ValueError,OverflowError):continue
    if not events:return
    since=trade["unmonitored_ms"]
    if since is not None:
        known={r["id"] for r in c.execute("SELECT id FROM ticks WHERE id=ANY(%s)",([i for i,_ in events],))}
        events=[(i,t) for i,t in events if i not in known]
        if not events:return
        first=events[0][1]
        if boundary("1",first)-boundary("1",since)<=REPLAY_LIMIT:
            rows=await_rest(worker,receiver,stop,minute_klines,cfg,boundary("1",since),first)
            engine.klines=lambda a,b:rows if (a,b)==(boundary("1",since),first) else (_ for _ in ()).throw(RuntimeError("replay cache boundary changed"))
            # If replay resolves before funding, no historical funding API is needed.
            if [r[0] for r in rows if r[0]<=boundary("1",first)]==list(range(boundary("1",since),boundary("1",first)+MINUTE,MINUTE)):
                preview=replay_interval(trade,[r for r in rows if r[0]<=boundary("1",first)],frozen(trade),since,first)
                if preview and (not trade.get("funding_at") or preview["ts"]<trade["funding_at"]):return
    at=trade.get("funding_at")
    if at and max(t for _,t in events)>=at:
        rate=await_rest(worker,receiver,stop,historical_funding,cfg,at)
        engine.funding_lookup=lambda t:rate if t==at else (_ for _ in ()).throw(RuntimeError("funding cache boundary changed"))

def run(stop):
    cfg=json.loads(CFG.read_text(encoding="utf-8-sig"))
    policy=Policy(fee=D(cfg["fee"]),slip=D(cfg["slip"]),notional=D(cfg["notional"]))
    cfg["_cancel"]=stop
    delay=1
    while not stop.is_set():
        heartbeat()
        receiver=None;worker=None
        session_cancel=threading.Event()
        session_cfg=dict(cfg,_cancel=session_cancel)
        try:
            with db(cfg) as c:
                if not c.execute("SELECT pg_try_advisory_lock(924301) AS ok").fetchone()["ok"]:
                    raise RuntimeError("another engine owns database")
                c.execute((ROOT/"schema.sql").read_text())
                gap(c,"startup/reconnect",policy)
                system_health(c,cfg)
                start_janitor(cfg,stop)
                if cfg.get("telegram_token"):
                    from telegram_ui import start_once
                    start_once(cfg,stop)
                backfill(c,cfg,stop)
                if stop.is_set():break
                backfill(c,cfg,stop)
                if stop.is_set():break
                for tf in (*INTERVALS,"Y"):refresh(c,tf)
                clock=clock_check(cfg)
                if clock:setting(c,"clock",json.dumps(clock))
                start_reports(cfg,stop)
                topics=["publicTrade.NOTUSDT","tickers.NOTUSDT",*["kline."+tf+".NOTUSDT" for tf in INTERVALS]]
                if cfg.get("book_diagnostics",True):topics.append("orderbook.50.NOTUSDT")
                receiver=BoundedReceiver(lambda:websocket.create_connection(cfg["ws"],timeout=2),topics,maxsize=int(cfg.get("receiver_queue_frames",20000)),cancel=stop)
                receiver.start()
                worker=RestWorker(maxsize=8,cancel=session_cancel)
                def no_live_rest(*args):raise RuntimeError("missing prefetched recovery input")
                engine=Engine(c,policy,klines=no_live_rest,funding_lookup=no_live_rest)
                engine.book_enabled=bool(cfg.get("book_diagnostics",True))
                last_trade=time.monotonic();catchup_done=False;report_at=0
                setting(c,"status","WARMUP")
                connected_at=time.monotonic()
                while not stop.is_set():
                    heartbeat()
                    item=receiver.get(timeout=.25)
                    received,msg=item if item else (time.monotonic(),{})
                    if msg.get("success") is False:raise RuntimeError("subscription rejected")
                    if time.monotonic()-received>20 or time.monotonic()-last_trade>90:raise RuntimeError("stale market stream or receiver backlog")
                    topic=msg.get("topic","")
                    engine.klines=no_live_rest;engine.funding_lookup=no_live_rest
                    prepare_recovery(c,engine,msg,session_cfg,worker,receiver,stop)
                    if not catchup_done and len(engine.good)==policy.warmup-1 and any(now()>=due for _,due in engine.pending.values()):
                        # Last REST catch-up before READY, outside the live frame transaction.
                        backfill_tf(c,cfg,"1",stop)
                        catchup_done=True
                    if time.monotonic()-received>20 or receiver.overflow or receiver.error is not None:
                        raise RuntimeError("receiver lost freshness during recovery")
                    with c.transaction():
                        if topic.startswith("publicTrade."):
                            for t in msg["data"]:
                                try:engine.tick(t)
                                except ValueError:
                                    # Persist an incident, not malformed market data or raw payloads.
                                    ident=t.get("i") if isinstance(t,dict) else None
                                    ts=t.get("T") if isinstance(t,dict) else None
                                    try:ts=int(ts)
                                    except (TypeError,ValueError,OverflowError):ts=None
                                    if ts is not None and not -2**63<=ts<2**63:ts=None
                                    engine.reject(str(ident)[:128] if ident is not None else None,ts,"malformed public trade")
                                if engine.requires_reconnect:break
                            last_trade=time.monotonic()
                        elif topic.startswith("orderbook."):
                            engine.orderbook(msg)
                        elif topic.startswith("tickers."):
                            if isinstance(msg.get("data"),dict):engine.ticker(msg["data"])
                        elif topic.startswith("kline."):
                            for k in msg["data"]:
                                engine.confirm(topic.split(".")[1],k)
                                if topic=="kline.1.NOTUSDT" and k.get("confirm") is True:last_trade=time.monotonic()
                                if engine.requires_reconnect:break
                        # Do not finalize while older queued frames may still contain trades.
                        if not engine.requires_reconnect:
                            if receiver.depth()==0:engine.finalize()
                            else:engine.finalize(now()-int(max(0,time.monotonic()-received)*1000))
                        if time.monotonic()-report_at>=10:
                            setting(c,"transport",json.dumps({"at":now(),"depth":receiver.depth(),**receiver.stats}))
                            report_at=time.monotonic()
                    if engine.requires_reconnect:
                        raise RuntimeError("market integrity recovery")
                    if len(engine.good)>=policy.warmup and time.monotonic()-connected_at>=600:delay=1
                gap(c,"service stop",policy)
        except Exception as e:
            session_cancel.set()
            if receiver:receiver.close();receiver=None
            if worker:worker.close();worker=None
            LOG.error("engine recovery: %s",safe(e,cfg))
            # Do not log DSNs or tokens. Mark an open simulation unmonitored in a fresh transaction.
            try:
                with db(cfg) as c:
                    if c.execute("SELECT pg_try_advisory_lock(924301) AS ok").fetchone()["ok"]:gap(c,"stream/database failure",policy)
            except Exception:pass
            import random
            stop.wait(delay+random.uniform(0,min(delay*.2,5)));delay=min(60,delay*2)
        finally:
            session_cancel.set()
            if receiver:receiver.close()
            if worker:worker.close()
if __name__=="__main__":
    flag=os.environ.get("NOT_STOP")
    try:_cfg=json.loads(CFG.read_text(encoding="utf-8-sig"))
    except Exception:_cfg=None
    setup_logging(flag,_cfg)
    LOG.info("service start pid=%s",os.getpid())
    stop=threading.Event()
    if flag:
        def watch():
            while not stop.wait(.5):
                if Path(flag).exists():stop.set()
        threading.Thread(target=watch,daemon=True).start()
    try:run(stop)
    except KeyboardInterrupt:stop.set()
