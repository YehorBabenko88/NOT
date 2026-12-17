import os, unittest
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
import storage_health as sh

DAY = 86400000
INSERT = ("INSERT INTO ticks(id,ts,p,q,side,seq,block_trade,rpi) VALUES (%s,%s,1,1,'Buy',NULL,false,false) "
          "ON CONFLICT DO NOTHING RETURNING id")       # the statement not_service.Engine.tick uses

@unittest.skipUnless(os.getenv("NOT_TEST_DSN"), "requires disposable PostgreSQL NOT_TEST_DSN")
class StorageTests(unittest.TestCase):
    def setUp(self):
        self.c = psycopg.connect(os.environ["NOT_TEST_DSN"], autocommit=True, row_factory=dict_row)
        self.c.execute("DROP SCHEMA IF EXISTS not_storage_test CASCADE; CREATE SCHEMA not_storage_test")
        self.c.execute("SET search_path=not_storage_test")
        self.c.execute(Path("schema.sql").read_text())
        self.now = sh.now_ms()
        self.days = [self.now - 3 * DAY, self.now - 2 * DAY, self.now - 3600000]
        for d, ts in enumerate(self.days):
            for i in range(50):
                self.c.execute(INSERT, (f"t{d}-{i}", ts + i))
    def tearDown(self):
        self.c.execute("DROP SCHEMA not_storage_test CASCADE"); self.c.close()
    def count(self, sql="SELECT count(*) AS n FROM ticks", *a):
        return self.c.execute(sql, a).fetchone()["n"]

    def test_ctid_cleanup_is_unsafe_on_partitions(self):
        """Why migrate() refuses until not_service.cleanup is changed."""
        self.c.execute("CREATE TABLE pt (id text, ts bigint) PARTITION BY RANGE (ts)")
        self.c.execute("CREATE TABLE pt_old PARTITION OF pt FOR VALUES FROM (0) TO (100)")
        self.c.execute("CREATE TABLE pt_new PARTITION OF pt FOR VALUES FROM (100) TO (200)")
        self.c.execute("INSERT INTO pt VALUES ('old',1),('new',150)")
        self.c.execute("DELETE FROM pt WHERE ctid IN (SELECT ctid FROM pt WHERE ts<100 LIMIT 10)")
        self.assertEqual(self.count("SELECT count(*) AS n FROM pt"), 0)   # the recent row is gone too

    def test_migrate_preserves_rows_and_dedup_semantics(self):
        with self.assertRaises(RuntimeError): sh.migrate(self.c, log=lambda *a: None)
        self.assertTrue(sh.migrate(self.c, confirm_cleanup=True, log=lambda *a: None))
        self.assertTrue(sh.is_partitioned(self.c))
        self.assertEqual(self.count(), 150)
        self.assertEqual(self.count("SELECT count(*) AS n FROM ticks_legacy"), 150)
        self.assertEqual(self.count("SELECT count(*) AS n FROM tick_ids"), 150)
        # Global uniqueness across partitions with the service's exact statement.
        self.assertIsNone(self.c.execute(INSERT, ("t0-1", self.now)).fetchone())      # old id, new day
        self.assertEqual(self.c.execute(INSERT, ("fresh", self.now)).fetchone()["id"], "fresh")
        self.assertIsNone(self.c.execute(INSERT, ("fresh", self.now + 5)).fetchone())
        # CHECK constraints survived.
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.c.execute("INSERT INTO ticks(id,ts,p,q,side) VALUES ('bad',%s,-1,1,'Buy')", (self.now,))
        self.assertFalse(sh.migrate(self.c, confirm_cleanup=True, log=lambda *a: None))   # idempotent

    def test_retention_by_partition_drop(self):
        sh.migrate(self.c, confirm_cleanup=True, log=lambda *a: None)
        dropped = sh.drop_partitions_before(self.c, self.now - DAY)
        self.assertEqual(len(dropped), 2)
        self.assertEqual(self.count(), 50)
        self.assertEqual(self.count("SELECT count(*) AS n FROM tick_ids"), 50)
        self.assertTrue(sh.ensure_partitions(self.c, self.now + 8 * DAY, days_ahead=9))

    def test_service_cleanup_partition_safe(self):
        from unittest.mock import patch
        from not_service import cleanup
        sh.migrate(self.c,confirm_cleanup=True,log=lambda *a:None)
        with patch("not_service.now",return_value=self.now):
            cleanup(self.c,{},batch=10)
        self.assertEqual(self.count(),50)
        self.assertEqual(self.count("SELECT count(*) AS n FROM tick_ids"),50)
        self.assertIsNone(self.c.execute(INSERT,("t2-1",self.now)).fetchone())
    def test_default_partition_retains_matching_dedup_until_deleted(self):
        sh.migrate(self.c,confirm_cleanup=True,log=lambda *a:None)
        ts=self.now-20*DAY
        self.c.execute(INSERT,("fallback-old",ts))
        self.assertEqual(self.count("SELECT count(*) AS n FROM ticks_default"),1)
        sh.drop_partitions_before(self.c,self.now-DAY)
        self.assertIsNone(self.c.execute(INSERT,("fallback-old",self.now)).fetchone())
        from not_service import cleanup
        from unittest.mock import patch
        with patch("not_service.now",return_value=self.now):cleanup(self.c,{},batch=10)
        self.assertEqual(self.count("SELECT count(*) AS n FROM ticks_default"),0)
        self.assertEqual(self.count("SELECT count(*) AS n FROM tick_ids WHERE id='fallback-old'"),0)
    def test_rollback_keeps_new_rows(self):
        sh.migrate(self.c, confirm_cleanup=True, log=lambda *a: None)
        self.c.execute(INSERT, ("after", self.now))
        self.assertTrue(sh.rollback(self.c, log=lambda *a: None))
        self.assertFalse(sh.is_partitioned(self.c))
        self.assertEqual(self.count(), 151)
        self.assertIsNone(self.c.execute(INSERT, ("after", self.now)).fetchone())   # PK dedup again

    def test_refuses_while_engine_runs(self):
        other = psycopg.connect(os.environ["NOT_TEST_DSN"], autocommit=True)
        try:
            other.execute("SELECT pg_advisory_lock(924301)")
            with self.assertRaises(RuntimeError): sh.migrate(self.c, confirm_cleanup=True, log=lambda *a: None)
            self.assertFalse(sh.is_partitioned(self.c))
        finally:
            other.close()

    def test_storage_report(self):
        r = sh.storage_report(self.c)
        self.assertEqual(r["level"], "UNKNOWN_CAPACITY")
        self.assertGreater(r["db_bytes"], 0)
        self.assertTrue(any(t["name"] == "ticks" for t in r["largest_tables"]))
        crit = sh.storage_report(self.c, capacity_bytes=r["db_bytes"])
        self.assertEqual(crit["level"], "CRITICAL")
        old = [{"at": self.now - 2 * DAY, "db_bytes": r["db_bytes"] - 10 * 1024 ** 3}]
        grow = sh.storage_report(self.c, capacity_bytes=r["db_bytes"] * 100, samples=old)
        self.assertGreater(grow["growth_bytes_per_day"], 4 * 1024 ** 3)
        self.assertIsNotNone(grow["days_until_critical"])

    def test_fingerprint_detects_changes(self):
        a = sh.fingerprint(self.c)
        self.c.execute("UPDATE ticks SET q=2 WHERE id='t0-0'")
        b = sh.fingerprint(self.c)
        self.assertEqual(a["ticks"][0], b["ticks"][0]); self.assertNotEqual(a["ticks"][1], b["ticks"][1])

    @unittest.skipUnless(os.getenv("NOT_PG_BIN"), "set NOT_PG_BIN to a pg_dump/pg_restore directory matching the server")
    def test_backup_restore_round_trip(self):
        admin = psycopg.conninfo.make_conninfo(os.environ["NOT_TEST_DSN"], dbname="postgres")
        src = "not_backup_src_test"
        with psycopg.connect(admin, autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {src} WITH (FORCE)"); a.execute(f"CREATE DATABASE {src}")
        dsn = psycopg.conninfo.make_conninfo(admin, dbname=src)
        try:
            with psycopg.connect(dsn, autocommit=True) as s:
                s.execute(Path("schema.sql").read_text())
                s.execute("INSERT INTO ticks(id,ts,p,q,side) SELECT 'x'||g,g,1,1,'Buy' FROM generate_series(1,1000) g")
            r = sh.verify_backup(dsn, admin, os.environ["NOT_PG_BIN"])
            self.assertTrue(r["ok"], r["differences"]); self.assertGreaterEqual(r["rows"], 1000)
        finally:
            with psycopg.connect(admin, autocommit=True) as a:
                a.execute(f"DROP DATABASE IF EXISTS {src} WITH (FORCE)")

if __name__ == "__main__":
    unittest.main()
