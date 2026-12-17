"""Real-time soak of the unmodified service against tests/fake_bybit.py with fault injection,
then an independent replay of every paper trade against the generated market path.

    pip install websockets
    NOT_SOAK_ADMIN_DSN=postgresql://postgres:pw@localhost/postgres python tests/soak.py [--fast]

Creates and drops a uniquely named disposable database. Takes ~45 minutes (warm-up needs 10 real minutes after
every recovery); --fast runs only the first recovery cycle (~25 minutes)."""
import json, os, subprocess, sys, tempfile, time, uuid
from decimal import Decimal as D
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fake_bybit import Exchange, MINUTE, now
from not_core import cluster

ROOT = Path(__file__).resolve().parent.parent
ADMIN = os.environ["NOT_SOAK_ADMIN_DSN"]
FAST = "--fast" in sys.argv
T0 = time.time()

def log(*a): print(f"[{(time.time()-T0)/60:5.1f}m]", *a, flush=True)

def main():
    name="notsoak_"+uuid.uuid4().hex[:16]
    with psycopg.connect(ADMIN, autocommit=True) as a:a.execute("CREATE DATABASE "+name)
    dsn=psycopg.conninfo.make_conninfo(ADMIN,dbname=name)
    try:
        with psycopg.connect(dsn,autocommit=True,row_factory=dict_row) as db:exercise(db,dsn)
    finally:
        with psycopg.connect(ADMIN,autocommit=True) as a:a.execute("DROP DATABASE "+name+" WITH (FORCE)")

def exercise(db,dsn):
    db.execute((ROOT/"schema.sql").read_text())
    # Stale material the janitor must remove (and live material it must keep).
    old = now()-3*86400000
    db.execute("INSERT INTO ticks SELECT 'stale'||g,%s+g,1,1,'Buy' FROM generate_series(1,30000) g", (old,))
    db.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (%s,1,1,1,1,0,'TOUCHED'),(%s,1,1,1,1,0,'UNKNOWN')", (old//MINUTE*MINUTE, old//MINUTE*MINUTE+MINUTE))
    db.execute("INSERT INTO clusters SELECT minute,1,1,0 FROM profiles")

    ex = Exchange(); ex.start()
    tmp = Path(tempfile.mkdtemp()); flag = tmp/"stop.flag"
    cfg = tmp/"config.json"
    cfg.write_text(json.dumps({"dsn": dsn, "rest": "http://127.0.0.1:18080", "ws": "ws://127.0.0.1:18081",
                               "fee": "0.00055", "slip": "0.0002", "notional": "100"}))
    env = dict(os.environ, NOT_CONFIG=str(cfg), NOT_STOP=str(flag), PYTHONUNBUFFERED="1")
    logf = open(tmp/"stdout.log", "w")
    proc = subprocess.Popen([sys.executable, str(ROOT/"not_service.py")], env=env, stdout=logf, stderr=subprocess.STDOUT)
    try:
        log("service pid", proc.pid, "logs", tmp)
    
        def status(): return db.execute("SELECT value FROM settings WHERE key='status'").fetchone()["value"]
        def open_trade(): return db.execute("SELECT * FROM trades WHERE closed_ms IS NULL").fetchone()
        def wait(pred, limit, what):
            end = time.time()+limit
            while time.time() < end:
                assert proc.poll() is None, "service process died"
                if pred(): log("ok:", what); return True
                time.sleep(2)
            raise AssertionError("TIMEOUT: "+what)
        def gaps(): return [r["reason"] for r in db.execute("SELECT reason FROM gaps ORDER BY id")]
    
        wait(lambda: db.execute("SELECT count(*) n FROM ticks WHERE ts<%s", (old+10**6,)).fetchone()["n"] == 0, 300, "janitor removed stale ticks")
        wait(lambda: status() == "READY", 16*60, "first warm-up READY")
        # Internet loss while a paper position is open: both REST and WS unreachable for 70 s.
        wait(lambda: open_trade() is not None, 10*60, "a paper position is open")
        t = open_trade()
        log("INJECT internet loss 70s; open trade", t and t["id"])
        ex.faults.down = True; ex.drop_all(); time.sleep(70); ex.faults.down = False
        wait(lambda: status() in ("WARMUP", "READY"), 180, "reconnected after internet loss")
        if t:
            wait(lambda: db.execute("SELECT unmonitored_ms FROM trades WHERE id=%s", (t["id"],)).fetchone()["unmonitored_ms"] is None, 120,
                 "position replayed through the outage")
        if not FAST:
            wait(lambda: status() == "READY", 14*60, "second warm-up READY")
            log("INJECT duplicate batch"); n = len(gaps()); ex.faults.duplicate = True; time.sleep(5)
            assert len(gaps()) == n, "duplicate trade batch caused an invalidation"
            burst = (now()//MINUTE+1)*MINUTE; ex.market.bursts.add(burst)
            log("INJECT 20000-trade burst at minute", burst)
            wait(lambda: db.execute("SELECT 1 FROM profiles WHERE minute=%s", (burst,)).fetchone() is not None, 200, "burst minute profiled")
            assert status() == "READY", "burst caused an invalidation: "+str(gaps()[n:])
            log("INJECT abrupt TCP drop"); ex.drop_all(); time.sleep(10)
            log("INJECT half-open silence 45s"); ex.faults.silent = True; time.sleep(45); ex.faults.silent = False; time.sleep(15)
            log("INJECT malformed price"); ex.faults.malformed = True; time.sleep(15)
            log("INJECT late trade"); ex.faults.late = True; time.sleep(130)   # past the partial first minute
            log("INJECT volume mismatch"); ex.faults.bad_volume = True; time.sleep(75)
            log("INJECT corrupt REST rows + drop"); ex.faults.rest_bad_rows = True; ex.drop_all(); time.sleep(20); ex.faults.rest_bad_rows = False
            wait(lambda: status() == "WARMUP", 120, "recovering after fault series")
        flag.write_text("stop")
        proc.wait(60)
        log("service exit code", proc.returncode, "exchange", ex.stats)
        if proc.returncode:raise AssertionError("service returned nonzero")
        verify(db, ex.market)
        print(open(tmp/"stdout.log").read()[-4000:])
    finally:
        flag.write_text("stop")
        if proc.poll() is None:
            try:proc.wait(20)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
        logf.close()
        print((tmp/"stdout.log").read_text(encoding="utf-8",errors="replace")[-4000:])


def verify(db, market):
    errors = []
    print("\nrecovery events:", [r["reason"] for r in db.execute("SELECT reason FROM gaps ORDER BY id")])
    print("profiles:", db.execute("SELECT state,count(*) n FROM profiles GROUP BY 1 ORDER BY 1").fetchall())
    print("cleanup:", db.execute("SELECT value FROM settings WHERE key='cleanup'").fetchone())
    # Every profile must equal the cluster of the generated trades of its minute.
    for p in db.execute("SELECT * FROM profiles WHERE minute>%s", (market.start-3600000,)):
        tr = market.trades(p["minute"], p["minute"]+MINUTE)
        r = cluster((x["p"], x["v"], x["S"]) for x in tr)
        if (r["delta_poc"], r["volume_poc"], r["buy"], r["sell"]) != (p["delta_poc"], p["volume_poc"], p["buy"], p["sell"]):
            errors.append(f"profile {p['minute']} differs from generated cluster")
    # OPEN levels must be untouched by the generated path after their minute (checked up to service stop).
    stop = db.execute("SELECT max(ts) t FROM ticks").fetchone()["t"]
    for p in db.execute("SELECT * FROM profiles WHERE state='OPEN'"):
        path = market.trades(p["minute"]+MINUTE, stop)
        if path and min(x["p"] for x in path) <= p["delta_poc"] <= max(x["p"] for x in path):
            errors.append(f"OPEN profile {p['minute']} at {p['delta_poc']} was touched")
    trades = db.execute("SELECT * FROM trades ORDER BY id").fetchall()
    print(f"\n{len(trades)} paper trades")
    for t in trades:
        print(f"  #{t['id']} dir={t['direction']} entry={t['entry']} target={t['target']} stop={t['stop']} "
              f"reason={t['reason']} gain={t['gain'] and round(t['gain']*100,3)}% held={(t['closed_ms'] or now())-t['opened_ms']}ms")
        src = t["source_minute"]
        before = market.trades(src+MINUTE, t["opened_ms"])
        if before and min(x["p"] for x in before) <= t["target"] <= max(x["p"] for x in before):
            errors.append(f"trade {t['id']} target was not naked at entry")
        if t["closed_ms"] is None: continue
        d = t["direction"]
        first = None
        for x in market.trades(t["opened_ms"]+1, t["closed_ms"]+MINUTE):
            if d*(x["p"]-t["stop"]) <= 0: first = ("STOP", x["T"]); break
            if d*(x["p"]-t["target"]) >= 0: first = ("TARGET", x["T"]); break
        if t["reason"] in ("TARGET", "STOP"):
            if not first: errors.append(f"trade {t['id']} {t['reason']} without the level being reached")
            elif first[0] != t["reason"] and not (t["reason"] == "STOP" and first[1]//MINUTE == t["closed_ms"]//MINUTE):
                errors.append(f"trade {t['id']} closed {t['reason']} but path first reached {first}")
        elif t["reason"] == "FUNDING_GUARD":
            if first: errors.append(f"trade {t['id']} funding exit after {first}")
            if t["closed_ms"] < t["funding_at"]-MINUTE: errors.append(f"trade {t['id']} funding exit too early")
        elif t["reason"] == "OUTAGE_STOP":
            print(f"    (modeled outage stop for trade {t['id']})")
    print("\nVERIFY:", "PASS" if not errors else "FAIL")
    for e in errors: print("  -", e)
    if errors:raise AssertionError("independent market verification failed: "+str(len(errors)))

if __name__ == "__main__":
    main()
