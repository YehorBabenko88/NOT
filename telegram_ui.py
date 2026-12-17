"""Allowlisted private Telegram chat; no shell, order, credential or remote service commands."""
import threading,time,logging,json
from datetime import datetime,timezone
import requests
from decimal import Decimal
from not_service import db,setting
LOG=logging.getLogger("not")
_started=False
def start_once(cfg,stop):
    global _started
    if _started:return
    _started=True
    threading.Thread(target=loop,args=(cfg,stop),daemon=True,name="telegram").start()
def authorized(message,chat,user):
    return (message.get("chat",{}).get("id")==chat and message.get("chat",{}).get("type")=="private" and message.get("from",{}).get("id")==user)
def stats(c,since=0):
    """Fixed-notional USDT drawdown, not percentage of undefined account equity."""
    r=c.execute("""WITH closed AS (
        SELECT *,gain*notional AS pnl, direction*(exit-entry)*notional/entry AS gross,
        fee*(entry+exit)*notional/entry AS commissions
        FROM trades WHERE closed_ms IS NOT NULL AND closed_ms>=%s),
        equity AS (SELECT sum(pnl) OVER(ORDER BY closed_ms,id) AS eq,closed_ms,id FROM closed),
        peaks AS (SELECT eq,greatest(0,max(eq) OVER(ORDER BY closed_ms,id)) AS peak FROM equity)
        SELECT count(*) n,count(*) FILTER(WHERE gain>0) wins,count(*) FILTER(WHERE gain<0) losses,
        count(*) FILTER(WHERE gain=0) flat,
        coalesce(sum(pnl),0) pnl,coalesce(sum(gross),0) gross,coalesce(sum(commissions),0) fees,
        coalesce(sum(funding*notional/entry),0) funding,
        coalesce(sum(pnl) FILTER(WHERE pnl>0),0) profit,
        coalesce(-sum(pnl) FILTER(WHERE pnl<0),0) loss,
        count(*) FILTER(WHERE direction=1) longs,count(*) FILTER(WHERE direction=-1) shorts,
        count(*) FILTER(WHERE reason='TARGET') targets,count(*) FILTER(WHERE reason='STOP') stops,
        count(*) FILTER(WHERE reason IN ('OUTAGE_STOP','OUTAGE_AMBIGUOUS')) outages,count(*) FILTER(WHERE reason='FUNDING_GUARD') guards,
        count(*) FILTER(WHERE exit_quality IN ('BOUNDARY_AMBIGUOUS','SYNTHETIC_STOP','OHLC_BOTH','TICK_DATA_MISMATCH')) uncertain,
        count(*) FILTER(WHERE exit_quality='LEGACY') legacy,
        count(*) FILTER(WHERE exit_quality='TICK_MODEL' AND entry_quality='MATCH_AT_ENTRY') tick_n,
        coalesce(sum(pnl) FILTER(WHERE exit_quality='TICK_MODEL' AND entry_quality='MATCH_AT_ENTRY' AND funding_quality='NONE'),0) tick_pnl,
        coalesce(avg((closed_ms-opened_ms)/60000.0),0) minutes,
        coalesce(avg(gain)*100,0) avg_pct,coalesce((SELECT max(peak-eq) FROM peaks),0) dd
        FROM closed""",(since,)).fetchone()
    pf=f"{r['profit']/r['loss']:.3f}" if r["loss"] else "N/A"
    return (f"NOTUSDT • PAPER\nСделок: {r['n']} (LONG {r['longs']} / SHORT {r['shorts']})\n"
            f"Плюс / минус / ноль: {r['wins']} / {r['losses']} / {r['flat']}\n"
            f"Win rate: {100*r['wins']/max(1,r['n']):.2f}%\n"
            f"Валовой PnL: {r['gross']:.4f} USDT\nКомиссии: {r['fees']:.4f} USDT\n"
            f"Учтённый funding: {r['funding']:.4f} USDT\nЧистый PnL: {r['pnl']:.4f} USDT\n"
            f"Средняя сделка: {r['avg_pct']:.3f}% / {r['minutes']:.1f} мин\n"
            f"Profit factor: {pf}\nМакс. просадка: {r['dd']:.4f} USDT\n"
            f"TP: {r['targets']} | SL: {r['stops']} | Аварийный SL: {r['outages']} | Funding guard: {r['guards']}\n"
            f"Неопределённые/синтетические: {r['uncertain']} | Legacy: {r['legacy']}\nТиковая модель: {r['tick_n']} | PnL без funding: {r['tick_pnl']:.4f} USDT")
def _fmt_ms(ms):
    return datetime.fromtimestamp(ms/1000,timezone.utc).strftime("%d.%m %H:%M:%S")
def pending_notifications(c):
    """Paper entries/exits not yet announced. The first call only records the current
    position in the trade log, so an install or restart never replays old history."""
    r=c.execute("SELECT value FROM settings WHERE key='tg_notified'").fetchone()
    if not r:
        top=c.execute("SELECT coalesce(max(id),0) id,coalesce(max(closed_ms),0) closed FROM trades").fetchone()
        state={"open_id":top["id"],"closed_ms":top["closed"],"closed_id":top["id"]}
        setting(c,"tg_notified",json.dumps(state));return [],state
    state=json.loads(r["value"]);out=[]
    for t in c.execute("SELECT * FROM trades WHERE id>%s ORDER BY id LIMIT 20",(state["open_id"],)):
        out.append(f"🟢 PAPER вход #{t['id']} {'LONG' if t['direction']==1 else 'SHORT'}\nВход {t['entry']:.8g} | TP {t['target']:.8g} | SL {t['stop']:.8g}\n"
                   f"Потенциал {100*t['potential']:.3f}% | POC 1m {_fmt_ms(t['source_minute'])} UTC")
        state["open_id"]=t["id"]
    for t in c.execute("""SELECT * FROM trades WHERE closed_ms IS NOT NULL AND (closed_ms>%s OR (closed_ms=%s AND id>%s))
                         ORDER BY closed_ms,id LIMIT 20""",(state["closed_ms"],state["closed_ms"],state["closed_id"])):
        out.append(f"{'✅' if t['gain']>0 else '🔴'} PAPER выход #{t['id']} {t['reason']}\n{t['entry']:.8g} → {t['exit']:.8g} | "
                   f"{100*t['gain']:.3f}% ({t['gain']*t['notional']:.4f} USDT)\nКачество: {t['entry_quality']} / {t['exit_quality']}")
        state["closed_ms"]=t["closed_ms"];state["closed_id"]=t["id"]
    return out,state
def loop(cfg,stop):
    base="https://api.telegram.org/bot"+cfg["telegram_token"]+"/"
    chat=int(cfg["telegram_chat_id"]); user=int(cfg["telegram_user_id"])
    buttons={"keyboard":[[{"text":"Статистика"},{"text":"Сегодня"},{"text":"7 дней"},{"text":"30 дней"}],[{"text":"Статус"},{"text":"Уровни"},{"text":"Индикаторы"}],[{"text":"Сделка"},{"text":"История"},{"text":"Качество данных"}],[{"text":"Исследование POC"},{"text":"Достоверность"},{"text":"Сервис"}],[{"text":"Эксперименты"},{"text":"Архив статистики"}],[{"text":"Пауза"},{"text":"Продолжить"}]],"resize_keyboard":True}
    def call(method,**data):
        r=requests.post(base+method,json=data,timeout=(5,35));r.raise_for_status()
        j=r.json()
        if not j.get("ok"):raise RuntimeError("Telegram API rejected request")
        return j["result"]
    handle=_handler(cfg,call,chat,user,buttons)
    offset=None;failures={};notify=str(cfg.get("telegram_notify","true")).lower()!="false"
    while not stop.is_set():
        try:
            if notify:
                # Notifications are best effort and never block commands.
                try:
                    with db(cfg) as c:messages,state=pending_notifications(c)
                    for text in messages:call("sendMessage",chat_id=chat,text=text[:3800])
                    if messages:
                        with db(cfg) as c:setting(c,"tg_notified",json.dumps(state))
                except Exception as e:
                    LOG.warning("telegram notification: %s",type(e).__name__)
            with db(cfg) as c:
                if offset is None:
                    r=c.execute("SELECT value FROM settings WHERE key='tg_offset'").fetchone()
                    offset=int(r["value"]) if r else 0
            for u in call("getUpdates",offset=offset,timeout=20,allowed_updates=["message"]):
                n=u["update_id"]+1
                m=u.get("message",{})
                try:
                    handle(u,m,n)
                except Exception as e:
                    # A command that fails deterministically must not block every later one.
                    failures[n]=failures.get(n,0)+1
                    if failures[n]<3:raise
                    LOG.warning("telegram command skipped after repeated failure: %s",type(e).__name__)
                    with db(cfg) as c:setting(c,"tg_offset",n)
                    if authorized(m,chat,user):
                        try:call("sendMessage",chat_id=chat,text="Команда не выполнена (ошибка сервиса, см. service.log).",reply_markup=buttons)
                        except Exception:pass
                failures.pop(n,None)
                offset=n
        except Exception as e:
            # Never log the exception text: request URLs contain the bot token.
            LOG.warning("telegram loop: %s",type(e).__name__)
            stop.wait(5)
def _handler(cfg,call,chat,user,buttons):
    def handle(u,m,n):
        if authorized(m,chat,user):
            cmd=m.get("text","")
            if cmd in ("Эксперименты","/experiments"):
                # Dedicated read-only connection; never nest report transactions
                # inside the command's write transaction.
                from research_report import telegram_summary,telegram_text
                with db(cfg) as report_conn:
                    snap=report_conn.execute("SELECT asof_ms,data FROM report_snapshots WHERE kind='shadow_7d' ORDER BY asof_ms DESC LIMIT 1").fetchone()
                    response=telegram_text(snap["data"])+"\nСнимок UTC: "+datetime.fromtimestamp(snap["asof_ms"]/1000,timezone.utc).strftime("%d.%m %H:%M") if snap else telegram_summary(report_conn,days=7)
                with db(cfg) as c:setting(c,"tg_offset",n)
                call("sendMessage",chat_id=chat,text=response[:3800],reply_markup=buttons)
                return
            with db(cfg) as c:
                with c.transaction():
                    if cmd in ("Пауза","/pause"):
                        setting(c,"paused","true");response="Новые входы запрещены. Открытая сделка сопровождается."
                    elif cmd in ("Продолжить","/resume"):
                        setting(c,"paused","false");response="Новые входы разрешены только после проверки готовности."
                    elif cmd in ("Статистика","/stats","Сегодня","7 дней","30 дней"):
                        ts=int(time.time()*1000)
                        since={"Сегодня":ts//86400000*86400000,"7 дней":ts-7*86400000,"30 дней":ts-30*86400000}.get(cmd,0)
                        response=stats(c,since)
                    elif cmd in ("История","/history"):
                        rows=c.execute("SELECT id,direction,entry,exit,reason,gain,closed_ms FROM trades WHERE closed_ms IS NOT NULL ORDER BY closed_ms DESC,id DESC LIMIT 10").fetchall()
                        response="Последние 10 сделок (UTC)\n"+"\n".join(f"#{r['id']} {'LONG' if r['direction']==1 else 'SHORT'} {r['entry']} → {r['exit']} {100*r['gain']:.3f}% {r['reason']} {datetime.fromtimestamp(r['closed_ms']/1000,timezone.utc):%d.%m %H:%M}" for r in rows) if rows else "Нет закрытых сделок"
                    elif cmd in ("Индикаторы","/ma"):
                        rows=c.execute("SELECT tf,data FROM analytics WHERE tf IN ('1','5','15','60','D','M','Y') ORDER BY tf").fetchall()
                        response="SMA/EMA (закрытые свечи)\n"+"\n".join(r["tf"]+": "+", ".join(n+"="+v[0][:12]+"/"+v[1][:12] for n,v in r["data"].get("ma",{}).items())+"; crosses="+str(r["data"].get("period_cross",[])) for r in rows)
                        response=response[:3800]
                    elif cmd in ("Исследование POC","/research"):
                        rows=c.execute("""SELECT h,
                          count(*) FILTER(WHERE first_touch_ms IS NOT NULL AND first_touch_ms-minute-60000<=h*60000) hits,
                          count(*) FILTER(WHERE first_touch_ms IS NOT NULL OR coalesce(censored_ms,last_observed_ms,minute+60000)>=minute+60000+h*60000) eligible
                          FROM poc_research CROSS JOIN (VALUES (5),(15),(30),(60),(240),(1440)) AS horizons(h)
                          WHERE data_quality='MATCH_AT_FINALIZATION' GROUP BY h ORDER BY h""").fetchall()
                        response="POC • наблюдаемые горизонты\nНе survival-оценка; неполные наблюдения исключены\n"+"\n".join(f"{r['h']} мин: {r['hits']}/{r['eligible']} ({100*r['hits']/r['eligible']:.1f}%)" if r["eligible"] else f"{r['h']} мин: недостаточно данных" for r in rows)
                    elif cmd in ("Достоверность","/confidence"):
                        rows=c.execute("SELECT entry_quality,exit_quality,funding_quality,count(*) n,coalesce(sum(gain*notional),0) pnl FROM trades WHERE closed_ms IS NOT NULL GROUP BY 1,2,3 ORDER BY 1,2,3").fetchall()
                        response="Достоверность модели (не реальные исполнения)\n"+"\n".join(f"{r['entry_quality']} / {r['exit_quality']} / {r['funding_quality']}: {r['n']} | {r['pnl']:.4f} USDT" for r in rows)
                    elif cmd in ("Сервис","/health"):
                        rows=c.execute("SELECT key,value FROM settings WHERE key IN ('status','history_progress','history_repair','system_health','disk_guard','cleanup','transport','orderbook','partition_cleanup','clock') ORDER BY key").fetchall()
                        cp=c.execute("SELECT ts,price FROM market_checkpoint").fetchone()
                        response="NOT • служба\n"+"\n".join(f"{r['key']}: {r['value']}" for r in rows)
                        if cp:response+=f"\nПоследний принятый тик: {datetime.fromtimestamp(cp['ts']/1000,timezone.utc):%d.%m %H:%M:%S} UTC"
                    elif cmd in ("Архив статистики","/archive"):
                        rows=c.execute("SELECT kind,asof_ms,data FROM report_snapshots WHERE kind='primary' ORDER BY asof_ms DESC LIMIT 5").fetchall()
                        response="Сохранённые почасовые снимки (UTC)\n"+"\n".join(f"{datetime.fromtimestamp(r['asof_ms']/1000,timezone.utc):%d.%m %H:%M}: n={r['data']['all']['n']} PnL={r['data']['all']['pnl']} USDT" for r in rows) if rows else "Снимки ещё не созданы"
                    elif cmd in ("Качество данных","/quality"):
                        g=c.execute("SELECT count(*) n FROM gaps").fetchone()["n"]
                        h=c.execute("SELECT tf,sum(missing_count) n FROM history_gaps GROUP BY tf ORDER BY tf").fetchall()
                        q=c.execute("SELECT state,count(*) n FROM profiles GROUP BY state ORDER BY state").fetchall()
                        z=c.execute("SELECT relname t,pg_total_relation_size(relid) b FROM pg_stat_user_tables WHERE relname IN ('ticks','clusters','profiles','candles','trades') ORDER BY relname").fetchall()
                        k=c.execute("SELECT value FROM settings WHERE key='cleanup'").fetchone()
                        audit=c.execute("SELECT status,count(*) n FROM minute_quality GROUP BY status").fetchall()
                        rejected=c.execute("SELECT reason,count(*) n FROM rejected_ticks GROUP BY reason ORDER BY n DESC LIMIT 10").fetchall()
                        roll=c.execute("SELECT tf,status,count(*) n FROM rollup_audit GROUP BY 1,2 ORDER BY 1,2").fetchall()
                        response=("Событий восстановления: "+str(g)+"\nКачество минут: "+str(audit)+"\nСвёртки TF: "+str(roll)+"\nОтклонённые тики: "+str(rejected)+"\nИсторические пропуски: "+str(h)+"\nPOC: "+str(q)+
                                  "\nРазмер таблиц, МБ: "+", ".join(f"{r['t']}={r['b']/1048576:.1f}" for r in z)+
                                  "\nПоследняя очистка: "+(k["value"] if k else "ещё не выполнялась"))
                    elif cmd in ("Сделка","/trade"):
                        r=c.execute("SELECT direction,entry,target,stop,potential,opened_ms,funding_at,unmonitored_ms FROM trades WHERE closed_ms IS NULL").fetchone()
                        response=(f"{'LONG' if r['direction']==1 else 'SHORT'} вход {r['entry']:.8g}\nTP {r['target']:.8g} | SL {r['stop']:.8g}\n"
                                  f"Потенциал: {100*r['potential']:.3f}%\nОткрыта: {datetime.fromtimestamp(r['opened_ms']/1000,timezone.utc):%d.%m %H:%M:%S} UTC"
                                  +("\nБез наблюдения с "+f"{datetime.fromtimestamp(r['unmonitored_ms']/1000,timezone.utc):%d.%m %H:%M:%S} UTC (будет сверена по 1m свечам)" if r["unmonitored_ms"] else "")
                                  ) if r else "Нет открытой сделки"
                    elif cmd in ("Уровни","/levels"):
                        r=c.execute("SELECT tf,count(*) n FROM levels GROUP BY tf ORDER BY tf").fetchall()
                        p=c.execute("SELECT count(*) n FROM profiles WHERE state='OPEN'").fetchone()["n"]
                        response="Naked Delta POC: "+str(p)+"\nУровни: "+str(r)
                    else:
                        r=c.execute("SELECT key,value FROM settings WHERE key IN ('paused','status','history_progress')").fetchall()
                        h=c.execute("SELECT coalesce(sum(missing_count),0) AS n FROM history_gaps").fetchone()["n"]
                        response="NOT paper-only\n"+str(r)+"\nНеподтвержденные исторические свечи: "+str(h)
                    setting(c,"tg_offset",n)
            call("sendMessage",chat_id=chat,text=response[:3800],reply_markup=buttons)
        else:
            with db(cfg) as c:setting(c,"tg_offset",n)
    return handle
