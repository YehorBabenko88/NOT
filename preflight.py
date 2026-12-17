"""Offline pre-install check. No exchange keys or trading routes; no DB deletion."""
import argparse, json, sys
from pathlib import Path
from decimal import Decimal as D
import psycopg
from not_core import Policy
from not_service import db,ROOT
import market_transport,orderbook,storage_health,experiment_engine,research_report,report_store,telegram_ui

def validate(cfg):
    Policy(fee=D(cfg["fee"]),slip=D(cfg["slip"]),notional=D(cfg["notional"]))
    for key in ("dsn","rest","ws"):
        if not isinstance(cfg.get(key),str) or not cfg[key]:raise ValueError("missing "+key)
    if not cfg["rest"].startswith(("https://","http://127.0.0.1:")) or not cfg["ws"].startswith(("wss://","ws://127.0.0.1:")):raise ValueError("invalid endpoint scheme")
    if cfg.get("telegram_token"):
        if not all(str(cfg.get(k,"")).isdigit() and int(cfg[k])>0 for k in ("telegram_chat_id","telegram_user_id")):raise ValueError("Telegram needs private chat/user IDs")
    if not 1<=int(cfg.get("receiver_queue_frames",20000))<=100000:raise ValueError("invalid queue")
    return True

def main():
    a=argparse.ArgumentParser()
    a.add_argument("--config",required=True);a.add_argument("--init-schema",action="store_true");a.add_argument("--collect-only",action="store_true")
    args=a.parse_args()
    try:
        cfg=json.loads(Path(args.config).read_text(encoding="utf-8-sig"))
        validate(cfg)
        with db(cfg) as c:
            if not c.execute("SELECT pg_try_advisory_lock(924301) AS ok").fetchone()["ok"]:raise RuntimeError("service is running")
            if args.init_schema:
                with c.transaction():c.execute((ROOT/"schema.sql").read_text())
            if args.collect_only:
                from not_service import setting
                setting(c,"paused","true")
            for table in ("candles","ticks","profiles","trades","minute_quality","report_snapshots","analytics_history"):
                if not c.execute("SELECT to_regclass(%s) IS NOT NULL AS ok",(table,)).fetchone()["ok"]:raise RuntimeError("schema missing")
        print("NOT_PREFLIGHT_PASS")
    except Exception as exc:
        # Never print config or DSN, including secrets in underlying exceptions.
        print("NOT_PREFLIGHT_FAIL:",type(exc).__name__,file=sys.stderr);raise SystemExit(1)
if __name__=="__main__":main()
