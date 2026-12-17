"""Storage qualification tools (issue #3): staged tick partitioning with rollback, backup
restore verification, and database-side storage monitoring. Nothing here runs automatically;
schema.sql and not_service.py are unchanged.

    python storage_health.py report  --dsn DSN [--capacity-gb 100] [--state storage-samples.json]
    python storage_health.py verify-backup --dsn DSN --admin-dsn ADMIN_DSN [--bin DIR]
    python storage_health.py migrate --dsn DSN --i-have-updated-cleanup     (service must be stopped)
    python storage_health.py rollback --dsn DSN                              (service must be stopped)

Partitioning design
-------------------
`ticks` becomes `PARTITION BY RANGE (ts)` with daily partitions. PostgreSQL requires every unique
key of a partitioned table to contain the partition key, so `id` alone can no longer be the
primary key. Global trade-id uniqueness moves to `tick_ids(id PRIMARY KEY, ts)` and a BEFORE
INSERT row trigger that inserts the id first and skips the row (RETURN NULL) if it exists.
The service's `INSERT ... ON CONFLICT DO NOTHING RETURNING id` therefore keeps its meaning:
a duplicate returns no row. Retention becomes DROP of whole day partitions plus a range delete
on tick_ids (both index-only work), instead of batched DELETE + VACUUM.

The previous ctid-only deletion was unsafe across partitions. The service now detects
partitioned ticks and calls drop_partitions_before; migration remains an explicit
stopped-service operation after a verified backup and deployment of compatible code.
"""
import argparse, hashlib, json, os, shutil, subprocess, sys, tempfile, time
from datetime import datetime, timezone, timedelta
from pathlib import Path

DAY = 86400000
ENGINE_LOCK = 924301          # same advisory lock as not_service.run
TICK_COLUMNS = "id,ts,p,q,side,seq,block_trade,rpi"

def now_ms():
    return time.time_ns() // 1000000

def _day(ms):
    return ms // DAY * DAY

def _name(day_ms):
    return "ticks_p" + datetime.fromtimestamp(day_ms / 1000, timezone.utc).strftime("%Y%m%d")

# --------------------------------------------------------------------- partitioning
def is_partitioned(c, table="ticks"):
    r = c.execute("SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                  "WHERE n.nspname=current_schema() AND c.relname=%s", (table,)).fetchone()
    return bool(r) and (r[0] if not isinstance(r, dict) else r["relkind"]) == "p"

def ensure_partitions(c, from_ms, days_ahead=7, table="ticks"):
    """Create missing daily partitions from from_ms's day through now + days_ahead."""
    created = []
    day = _day(from_ms); last = _day(now_ms()) + days_ahead * DAY
    while day <= last:
        name = _name(day)
        exists = c.execute("SELECT to_regclass(%s) IS NOT NULL AS e", (name,)).fetchone()
        exists = exists["e"] if isinstance(exists, dict) else exists[0]
        if not exists:
            c.execute(f"CREATE TABLE {name} PARTITION OF {table} FOR VALUES FROM ({day}) TO ({day + DAY})")
            created.append(name)
        day += DAY
    return created

def partitions(c, table="ticks"):
    rows = c.execute("""SELECT child.relname AS name, pg_get_expr(child.relpartbound, child.oid) AS bound
        FROM pg_inherits i JOIN pg_class parent ON parent.oid=i.inhparent JOIN pg_class child ON child.oid=i.inhrelid
        JOIN pg_namespace n ON n.oid=parent.relnamespace WHERE parent.relname=%s AND n.nspname=current_schema()
        ORDER BY child.relname""", (table,)).fetchall()
    return [r["name"] if isinstance(r, dict) else r[0] for r in rows]

def drop_partitions_before(c, cutoff_ms, table="ticks"):
    """Retention replacement for the ctid DELETE: drop whole days older than cutoff, then
    forget their ids. Never touches the default partition or the current day."""
    dropped = []
    cutoff = _day(cutoff_ms)
    for name in partitions(c, table):
        if not name.startswith("ticks_p"):
            continue
        day = int(datetime.strptime(name[7:], "%Y%m%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
        if day + DAY <= cutoff:
            c.execute(f"DROP TABLE {name}")
            dropped.append(name)
    # DEFAULT and partially expired partitions may still contain rows. Retain
    # their global dedup ids; remove metadata only for actually removed rows.
    c.execute("DELETE FROM tick_ids i WHERE i.ts < %s AND NOT EXISTS (SELECT 1 FROM ticks t WHERE t.id=i.id AND t.ts=i.ts)", (cutoff,))
    return dropped

DEDUP_FUNCTION = """
CREATE OR REPLACE FUNCTION tick_dedup() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO tick_ids(id, ts) VALUES (NEW.id, NEW.ts) ON CONFLICT DO NOTHING;
  IF NOT FOUND THEN RETURN NULL; END IF;
  RETURN NEW;
END $$;
"""

def _lock(c):
    r = c.execute("SELECT pg_try_advisory_lock(%s) AS ok", (ENGINE_LOCK,)).fetchone()
    if not (r["ok"] if isinstance(r, dict) else r[0]):
        raise RuntimeError("the engine holds the database lock: stop the service first")

def migrate(c, batch_days=1, confirm_cleanup=False, log=print):
    """Forward migration. Idempotent stages, final swap in one transaction.
    Keeps the original table as ticks_legacy for rollback."""
    if not confirm_cleanup:
        raise RuntimeError("refusing: operator must verify partition-aware service installed and tested backup exists")
    if is_partitioned(c):
        log("ticks already partitioned"); return False
    _lock(c)
    try:
        prior=c.execute("SELECT to_regclass('ticks_partitioned_rolled_back') IS NOT NULL AS e").fetchone()
        if prior["e"] if isinstance(prior,dict) else prior[0]:
            raise RuntimeError("prior rollback artifacts exist; archive/clean them explicitly before remigration")
        c.execute("CREATE TABLE IF NOT EXISTS tick_ids(id text PRIMARY KEY, ts bigint NOT NULL)")
        c.execute("CREATE INDEX IF NOT EXISTS tick_ids_ts ON tick_ids(ts)")
        c.execute(f"""CREATE TABLE IF NOT EXISTS ticks_new (LIKE ticks INCLUDING DEFAULTS INCLUDING CONSTRAINTS EXCLUDING INDEXES)
                      PARTITION BY RANGE (ts)""")
        c.execute("CREATE TABLE IF NOT EXISTS ticks_new_default PARTITION OF ticks_new DEFAULT")
        lo = c.execute("SELECT coalesce(min(ts), %s) AS lo FROM ticks", (now_ms(),)).fetchone()
        lo = lo["lo"] if isinstance(lo, dict) else lo[0]
        day = _day(lo); last = _day(now_ms()) + 7 * DAY
        while day <= last:
            name = _name(day) + "_n"
            c.execute(f"CREATE TABLE IF NOT EXISTS {name} PARTITION OF ticks_new FOR VALUES FROM ({day}) TO ({day + DAY})")
            day += DAY
        c.execute("CREATE INDEX IF NOT EXISTS ticks_new_ts ON ticks_new(ts)")
        c.execute("CREATE INDEX IF NOT EXISTS ticks_new_id ON ticks_new(id)")
        c.execute(DEDUP_FUNCTION)
        c.execute("DROP TRIGGER IF EXISTS tick_dedup ON ticks_new")
        c.execute("CREATE TRIGGER tick_dedup BEFORE INSERT ON ticks_new FOR EACH ROW EXECUTE FUNCTION tick_dedup()")
        # Bulk copy by day; the trigger fills tick_ids and makes a resumed copy idempotent.
        start = _day(lo); end = now_ms() + DAY
        while start < end:
            with c.transaction():
                n = c.execute(f"INSERT INTO ticks_new({TICK_COLUMNS}) SELECT {TICK_COLUMNS} FROM ticks WHERE ts>=%s AND ts<%s",
                              (start, start + batch_days * DAY)).rowcount
            if n: log(f"copied {n} ticks from {datetime.fromtimestamp(start/1000, timezone.utc):%Y-%m-%d}")
            start += batch_days * DAY
        with c.transaction():
            c.execute("LOCK TABLE ticks IN ACCESS EXCLUSIVE MODE")
            c.execute(f"INSERT INTO ticks_new({TICK_COLUMNS}) SELECT {TICK_COLUMNS} FROM ticks t "
                      "WHERE NOT EXISTS (SELECT 1 FROM tick_ids i WHERE i.id=t.id)")
            old = c.execute("SELECT count(*) AS n FROM ticks").fetchone()
            new = c.execute("SELECT count(*) AS n FROM ticks_new").fetchone()
            old, new = (old["n"], new["n"]) if isinstance(old, dict) else (old[0], new[0])
            if old != new:
                raise RuntimeError(f"row count mismatch {old} != {new}; nothing swapped")
            c.execute("ALTER TABLE ticks RENAME TO ticks_legacy")
            c.execute("ALTER INDEX IF EXISTS ticks_ts RENAME TO ticks_legacy_ts")
            c.execute("ALTER TABLE ticks_new RENAME TO ticks")
            c.execute("ALTER INDEX ticks_new_ts RENAME TO ticks_ts")
            c.execute("ALTER INDEX ticks_new_id RENAME TO ticks_id")
            c.execute("ALTER TABLE ticks_new_default RENAME TO ticks_default")
            for name in partitions(c):
                if name.endswith("_n"):
                    c.execute(f"ALTER TABLE {name} RENAME TO {name[:-2]}")
        log(f"swapped: {new} ticks partitioned; original kept as ticks_legacy")
        return True
    finally:
        c.execute("SELECT pg_advisory_unlock(%s)", (ENGINE_LOCK,))

def rollback(c, log=print):
    """Restore the unpartitioned table, including ticks written after the migration."""
    if not is_partitioned(c):
        log("ticks is not partitioned; nothing to roll back"); return False
    exists = c.execute("SELECT to_regclass('ticks_legacy') IS NOT NULL AS e").fetchone()
    if not (exists["e"] if isinstance(exists, dict) else exists[0]):
        raise RuntimeError("ticks_legacy is missing; restore from backup instead")
    _lock(c)
    try:
        with c.transaction():
            c.execute("LOCK TABLE ticks IN ACCESS EXCLUSIVE MODE")
            n = c.execute(f"INSERT INTO ticks_legacy({TICK_COLUMNS}) SELECT {TICK_COLUMNS} FROM ticks ON CONFLICT (id) DO NOTHING").rowcount
            c.execute("ALTER TABLE ticks RENAME TO ticks_partitioned_rolled_back")
            c.execute("ALTER INDEX IF EXISTS ticks_ts RENAME TO ticks_partitioned_ts")
            c.execute("ALTER INDEX IF EXISTS ticks_id RENAME TO ticks_partitioned_id")
            c.execute("ALTER TABLE ticks_legacy RENAME TO ticks")
            c.execute("ALTER INDEX IF EXISTS ticks_legacy_ts RENAME TO ticks_ts")
        log(f"rolled back; {n} post-migration ticks carried over. Drop ticks_partitioned_rolled_back, its partitions and tick_ids after checking.")
        return True
    finally:
        c.execute("SELECT pg_advisory_unlock(%s)", (ENGINE_LOCK,))

# --------------------------------------------------------------------- backup verification
def _tool(name, bindir=None):
    path = str(Path(bindir) / name) if bindir else shutil.which(name)
    if not path or not (Path(path).exists() or shutil.which(path)):
        raise FileNotFoundError(f"{name} not found (pass --bin)")
    return path

def fingerprint(c, exclude=()):
    """Per-table row count and an order-independent content checksum (sum of row md5 prefixes)."""
    out = {}
    tables = c.execute("SELECT tablename FROM pg_tables WHERE schemaname=current_schema() ORDER BY 1").fetchall()
    for r in tables:
        t = r["tablename"] if isinstance(r, dict) else r[0]
        if t in exclude:
            continue
        # Order-independent and constant-memory: sum of 60-bit row-hash prefixes.
        row = c.execute(f"SELECT count(*) AS n, coalesce(sum(('x'||substr(md5(t::text),1,15))::bit(60)::bigint::numeric),0)::text AS h "
                        f'FROM "{t}" t').fetchone()
        out[t] = (row["n"], row["h"]) if isinstance(row, dict) else (row[0], row[1])
    return out

def verify_backup(dsn, admin_dsn, bindir=None, keep_file=None, connect=None):
    """pg_dump -Fc the database, restore into a scratch database, compare fingerprints, drop it.
    Run during a quiet period or with the service stopped: concurrent writes make counts differ."""
    import psycopg
    connect = connect or (lambda d: psycopg.connect(d, autocommit=True))
    scratch = "not_restore_check_" + str(os.getpid())
    with tempfile.TemporaryDirectory() as tmp:
        dump = Path(keep_file) if keep_file else Path(tmp) / "not.dump"
        started = time.monotonic()
        subprocess.run([_tool("pg_dump", bindir), "-Fc", "--no-owner", "-f", str(dump), "-d", dsn],
                       check=True, capture_output=True, timeout=7200)
        dumped = time.monotonic()
        with connect(admin_dsn) as a:
            a.execute(f'DROP DATABASE IF EXISTS "{scratch}"')
            a.execute(f'CREATE DATABASE "{scratch}"')
        try:
            target = psycopg.conninfo.make_conninfo(admin_dsn, dbname=scratch)
            subprocess.run([_tool("pg_restore", bindir), "--no-owner", "--exit-on-error", "-d", target, str(dump)],
                           check=True, capture_output=True, timeout=7200)
            restored = time.monotonic()
            with connect(dsn) as src, connect(target) as dst:
                a, b = fingerprint(src), fingerprint(dst)
            diff = {t: {"source": a.get(t), "restored": b.get(t)} for t in sorted(set(a) | set(b)) if a.get(t) != b.get(t)}
            return {"ok": not diff, "tables": len(a), "rows": sum(v[0] for v in a.values()),
                    "dump_bytes": dump.stat().st_size, "dump_seconds": round(dumped - started, 2),
                    "restore_seconds": round(restored - dumped, 2), "differences": diff}
        finally:
            with connect(admin_dsn) as a:
                a.execute(f'DROP DATABASE IF EXISTS "{scratch}" WITH (FORCE)')

# --------------------------------------------------------------------- storage monitoring
def storage_report(c, capacity_bytes=None, samples=None, warn=0.8, crit=0.9):
    """Database-side view. PostgreSQL cannot report the free space of a remote host's disk
    through SQL; with --capacity-gb (the volume or quota size the DBA allots) the report turns
    database size + WAL into a used fraction and projects days to full from stored samples."""
    q = lambda sql, *a: c.execute(sql, a).fetchone()
    first = lambda r: r[list(r)[0]] if isinstance(r, dict) else r[0]
    db = int(first(q("SELECT pg_database_size(current_database())")))
    tables = c.execute("""SELECT relname AS name, pg_total_relation_size(relid) AS bytes, n_live_tup AS live, n_dead_tup AS dead,
        last_autovacuum FROM pg_stat_user_tables ORDER BY 2 DESC LIMIT 10""").fetchall()
    tables = [dict(r) if isinstance(r, dict) else dict(zip(("name", "bytes", "live", "dead", "last_autovacuum"), r)) for r in tables]
    for t in tables:
        t["last_autovacuum"] = str(t["last_autovacuum"]) if t["last_autovacuum"] else None
        t["dead_ratio"] = round(t["dead"] / (t["live"] + t["dead"]), 4) if t["live"] + t["dead"] else 0
    wal = None
    try:
        with c.transaction():
            wal = int(first(q("SELECT coalesce(sum(size),0) FROM pg_ls_waldir()")))
    except Exception:
        wal = None            # needs pg_monitor or superuser; reported as unknown, not zero
    t = now_ms()
    sample = {"at": t, "db_bytes": db}
    history = [s for s in (samples or []) if s.get("at", 0) < t] + [sample]
    growth = None
    old = [s for s in history if t - s["at"] >= 3600000]
    if old:
        base = old[-1] if t - old[-1]["at"] <= 30 * DAY else old[0]
        growth = (db - base["db_bytes"]) / ((t - base["at"]) / DAY)
    used = db + (wal or 0)
    level = "UNKNOWN_CAPACITY"; days_left = None
    if capacity_bytes:
        frac = used / capacity_bytes
        level = "CRITICAL" if frac >= crit else "WARNING" if frac >= warn else "OK"
        if growth and growth > 0:
            days_left = round((capacity_bytes * crit - used) / growth, 1)
            if days_left < 7 and level == "OK":
                level = "WARNING"
    return {"level": level, "db_bytes": db, "wal_bytes": wal, "used_fraction": round(used / capacity_bytes, 4) if capacity_bytes else None,
            "growth_bytes_per_day": round(growth) if growth is not None else None, "days_until_critical": days_left,
            "largest_tables": tables, "sample": sample, "history": history[-500:]}

def main(argv=None):
    import psycopg
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("report"); r.add_argument("--dsn", required=True); r.add_argument("--capacity-gb", type=float)
    r.add_argument("--state", help="JSON file that keeps size samples for growth projection")
    v = sub.add_parser("verify-backup"); v.add_argument("--dsn", required=True); v.add_argument("--admin-dsn", required=True)
    v.add_argument("--bin"); v.add_argument("--keep")
    m = sub.add_parser("migrate"); m.add_argument("--dsn", required=True); m.add_argument("--i-have-updated-cleanup", action="store_true")
    b = sub.add_parser("rollback"); b.add_argument("--dsn", required=True)
    a = p.parse_args(argv)
    if a.cmd == "verify-backup":
        result = verify_backup(a.dsn, a.admin_dsn, a.bin, a.keep)
        print(json.dumps(result, indent=2)); raise SystemExit(0 if result["ok"] else 1)
    with psycopg.connect(a.dsn, autocommit=True) as c:
        if a.cmd == "report":
            samples = json.loads(Path(a.state).read_text()) if a.state and Path(a.state).exists() else []
            result = storage_report(c, int(a.capacity_gb * 1024 ** 3) if a.capacity_gb else None, samples)
            if a.state:
                Path(a.state).write_text(json.dumps(result.pop("history")))
            else:
                result.pop("history")
            print(json.dumps(result, indent=2, default=str))
            raise SystemExit({"OK": 0, "UNKNOWN_CAPACITY": 0, "WARNING": 1, "CRITICAL": 2}[result["level"]])
        if a.cmd == "migrate":
            migrate(c, confirm_cleanup=a.i_have_updated_cleanup)
        else:
            rollback(c)

if __name__ == "__main__":
    main()
