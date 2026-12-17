"""Allowlisted private Telegram chat; no shell, order, credential or remote service commands."""
import threading,time
import requests
from decimal import Decimal
from not_service import db,setting
_started=False
def start_once(cfg,stop):
    global _started
    if _started:return
    _started=True
    threading.Thread(target=loop,args=(cfg,stop),daemon=True,name="telegram").start()
def authorized(message,chat,user):
    return (message.get("chat",{}).get("id")==chat and message.get("chat",{}).get("type")=="private" and message.get("from",{}).get("id")==user)
def loop(cfg,stop):
    base="https://api.telegram.org/bot"+cfg["telegram_token"]+"/"
    chat=int(cfg["telegram_chat_id"]); user=int(cfg["telegram_user_id"])
    buttons={"keyboard":[[{"text":"Статистика"},{"text":"Статус"}],[{"text":"Пауза"},{"text":"Продолжить"}],[{"text":"Уровни"},{"text":"Сделка"}]],"resize_keyboard":True}
    def call(method,**data):
        r=requests.post(base+method,json=data,timeout=(5,35));r.raise_for_status()
        j=r.json()
        if not j.get("ok"):raise RuntimeError("Telegram API rejected request")
        return j["result"]
    offset=None
    while not stop.is_set():
        try:
            with db(cfg) as c:
                if offset is None:
                    r=c.execute("SELECT value FROM settings WHERE key='tg_offset'").fetchone()
                    offset=int(r["value"]) if r else 0
            for u in call("getUpdates",offset=offset,timeout=20,allowed_updates=["message"]):
                n=u["update_id"]+1
                m=u.get("message",{})
                if authorized(m,chat,user):
                    cmd=m.get("text","")
                    with db(cfg) as c:
                        with c.transaction():
                            if cmd in ("Пауза","/pause"):
                                setting(c,"paused","true");response="Новые входы запрещены. Открытая сделка сопровождается."
                            elif cmd in ("Продолжить","/resume"):
                                setting(c,"paused","false");response="Новые входы разрешены только после проверки готовности."
                            elif cmd in ("Статистика","/stats"):
                                r=c.execute("""SELECT count(*) n,count(*) FILTER(WHERE gain>0) wins,count(*) FILTER(WHERE gain<=0) losses,
                                coalesce(sum(gain*notional),0) pnl,count(*) FILTER(WHERE reason='OUTAGE_STOP') outages,
                                count(*) FILTER(WHERE reason='FUNDING_GUARD') guards,
                                coalesce(sum(gain*notional) FILTER(WHERE gain>0),0) profit,
                                coalesce(-sum(gain*notional) FILTER(WHERE gain<0),0) loss
                                FROM trades WHERE closed_ms IS NOT NULL""").fetchone()
                                response=f"Paper NOTUSDT\nСделок: {r['n']}\nПлюс/минус: {r['wins']}/{r['losses']}\nWin rate: {100*r['wins']/max(1,r['n']):.2f}%\nPnL: {r['pnl']:.4f} USDT\nProfit factor: {r['profit']/r['loss']:.3f}" if r["loss"] else f"Paper NOTUSDT\nСделок: {r['n']}\nПлюс/минус: {r['wins']}/{r['losses']}\nPnL: {r['pnl']:.4f} USDT\nProfit factor: N/A"
                                response+=f"\nАварийных SL: {r['outages']}\nFunding guard: {r['guards']}"
                            elif cmd in ("Сделка","/trade"):
                                r=c.execute("SELECT direction,entry,target,stop,potential FROM trades WHERE closed_ms IS NULL").fetchone()
                                response=str(r) if r else "Нет открытой сделки"
                            elif cmd in ("Уровни","/levels"):
                                r=c.execute("SELECT tf,count(*) n FROM levels GROUP BY tf ORDER BY tf").fetchall()
                                p=c.execute("SELECT count(*) n FROM profiles WHERE state='OPEN'").fetchone()["n"]
                                response="Naked Delta POC: "+str(p)+"\nУровни: "+str(r)
                            else:
                                r=c.execute("SELECT key,value FROM settings WHERE key IN ('paused','status','history_progress')").fetchall()
                                h=c.execute("SELECT coalesce(sum(missing_count),0) AS n FROM history_gaps").fetchone()["n"]
                                response="NOT paper-only\n"+str(r)+"\nНеподтвержденные исторические свечи: "+str(h)
                            setting(c,"tg_offset",n)
                    call("sendMessage",chat_id=chat,text=response,reply_markup=buttons)
                else:
                    with db(cfg) as c:setting(c,"tg_offset",n)
                offset=n
        except Exception:
            stop.wait(5)
