"""Read-only public NOTUSDT qualification. Never authenticates or trades.
Collect full confirmed UTC minutes, report strict and flag-filtered reconciliation.
The first partial minute is excluded. No automatic change to production validation."""
import argparse,json,os,time
from collections import defaultdict
from decimal import Decimal as D
from pathlib import Path
import requests,websocket
MINUTE=60000
def now():return time.time_ns()//1000000
def summary(rows,k):
    expected=D(k["volume"]);lo=D(k["low"]);hi=D(k["high"])
    variants={}
    for name,pred in (("all",lambda r:True),("no_block",lambda r:not r["BT"]),("no_rpi",lambda r:not r["RPI"]),("no_block_or_rpi",lambda r:not r["BT"] and not r["RPI"])):
        sample=[r for r in rows if pred(r)]
        volume=sum((r["v"] for r in sample),D(0))
        minp=min((r["p"] for r in sample),default=None);maxp=max((r["p"] for r in sample),default=None)
        match=volume==expected and ((not sample and expected==0) or (minp==lo and maxp==hi))
        variants[name]={"n":len(sample),"volume":str(volume),"low":str(minp) if minp is not None else None,"high":str(maxp) if maxp is not None else None,"match":match}
    return {"start_ms":int(k["start"]),"expected_volume":str(expected),"expected_low":str(lo),"expected_high":str(hi),"variants":variants}
def probe(rest,ws_url,minutes):
    result={"symbol":"NOTUSDT","endpoint":ws_url,"status":"INCOMPLETE","minutes":[],"duplicates":0,"late_events":0,"sequence_decreases":0,"block_count":0,"rpi_count":0,"malformed":0}
    ws=None
    try:
        sent=now()
        response=requests.get(rest+"/v5/market/time",timeout=10)
        response.raise_for_status()
        server=response.json()
        if server["retCode"]!=0:raise RuntimeError("server time rejected")
        offset=int(server["time"])-(sent+now())//2
        result["server_offset_ms"]=offset
        ws=websocket.create_connection(ws_url,timeout=5)
        ws.send(json.dumps({"op":"subscribe","args":["publicTrade.NOTUSDT","kline.1.NOTUSDT"]}))
        first=((now()+offset)//MINUTE+1)*MINUTE
        target=first+minutes*MINUTE
        pending={};ticks=defaultdict(list);seen=set();finalized=set()
        watermark=0;last_seq=None;ping=0;last=now()
        deadline=time.monotonic()+minutes*60+100
        while time.monotonic()<deadline:
            if now()-ping>15000:ws.send(json.dumps({"op":"ping"}));ping=now()
            try:msg=json.loads(ws.recv())
            except websocket.WebSocketTimeoutException:msg={}
            if msg:last=now()
            if now()-last>30000:raise RuntimeError("stale public stream")
            if msg.get("success") is False:raise RuntimeError("subscription rejected")
            if msg.get("topic")=="publicTrade.NOTUSDT":
                for t in msg["data"]:
                    try:
                        ident=str(t["i"]);ts=int(t["T"]);p=D(t["p"]);v=D(t["v"])
                        if not ident or not p.is_finite() or not v.is_finite() or p<=0 or v<=0 or t["S"] not in ("Buy","Sell"):raise ValueError()
                        if ident in seen:result["duplicates"]+=1;continue
                        seen.add(ident)
                        m=ts//MINUTE*MINUTE
                        if ts<watermark or m in finalized:result["late_events"]+=1
                        watermark=max(watermark,ts)
                        seq=t.get("seq")
                        if seq is not None:
                            seq=int(seq)
                            if last_seq is not None and seq<last_seq:result["sequence_decreases"]+=1
                            last_seq=max(last_seq or seq,seq)
                        if first<=m<target:
                            item={"p":p,"v":v,"BT":t.get("BT") is True,"RPI":t.get("RPI") is True}
                            result["block_count"]+=int(item["BT"]);result["rpi_count"]+=int(item["RPI"])
                            ticks[m].append(item)
                    except (ValueError,TypeError,KeyError,ArithmeticError):result["malformed"]+=1
            if msg.get("topic")=="kline.1.NOTUSDT":
                for k in msg["data"]:
                    m=int(k["start"])
                    if k.get("confirm") is True and first<=m<target and m not in finalized:
                        pending[m]=(k,time.monotonic()+5)
            for m,(k,due) in list(pending.items()):
                if time.monotonic()<due:continue
                del pending[m];finalized.add(m)
                r=summary(ticks.pop(m,[]),k)
                result["minutes"].append(r)
                print(json.dumps(r),flush=True)
            if len(finalized)==minutes:
                result["status"]="MATCH" if all(r["variants"]["all"]["match"] for r in result["minutes"]) and not result["late_events"] and not result["malformed"] else "MISMATCH"
                break
    except Exception as e:
        # Only type and sanitized network/HTTP status; no secret values.
        result["status"]="BLOCKED_OR_ERROR"
        result["error_type"]=type(e).__name__
        if isinstance(e,requests.HTTPError) and e.response is not None:result["http_status"]=e.response.status_code
        if isinstance(e,websocket.WebSocketBadStatusException):result["http_status"]=e.status_code
    finally:
        if ws:ws.close()
    return result
def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--minutes",type=int,default=3)
    parser.add_argument("--out",default="live-probe.json")
    args=parser.parse_args()
    if not 1<=args.minutes<=60:parser.error("minutes must be 1..60")
    r=probe(os.getenv("NOT_BYBIT_REST","https://api.bybit.com"),os.getenv("NOT_BYBIT_WS","wss://stream.bybit.com/v5/public/linear"),args.minutes)
    Path(args.out).write_text(json.dumps(r,indent=2),encoding="utf-8")
    print(json.dumps(r,indent=2))
    raise SystemExit(0 if r["status"]=="MATCH" else 1)
if __name__=="__main__":main()
