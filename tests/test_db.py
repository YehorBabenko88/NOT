import os,unittest
import psycopg
from pathlib import Path
from psycopg.errors import UniqueViolation
@unittest.skipUnless(os.getenv("NOT_TEST_DSN"),"requires disposable PostgreSQL NOT_TEST_DSN")
class DBTests(unittest.TestCase):
    def setUp(self):
        self.c=psycopg.connect(os.environ["NOT_TEST_DSN"],autocommit=True)
        self.c.execute("CREATE SCHEMA IF NOT EXISTS not_test")
        self.c.execute("SET search_path=not_test")
        self.c.execute(Path("schema.sql").read_text())
        self.c.execute("TRUNCATE trades,profiles,ticks RESTART IDENTITY CASCADE")
    def tearDown(self):
        self.c.execute("DROP SCHEMA not_test CASCADE");self.c.close()
    def test_dedup_and_single_position(self):
        self.c.execute("INSERT INTO ticks VALUES ('x',1,1,1,'Buy')")
        self.c.execute("INSERT INTO ticks VALUES ('x',1,1,1,'Buy') ON CONFLICT DO NOTHING")
        self.assertEqual(self.c.execute("SELECT count(*) FROM ticks").fetchone()[0],1)
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state) VALUES (1,1,1,1,1,0,'OPEN'),(2,1,1,1,1,0,'OPEN')")
        sql="INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip) VALUES (%s,1,1,1,2,.97,.99,100,.00055,.0002)"
        self.c.execute(sql,(1,))
        with self.assertRaises(UniqueViolation):self.c.execute(sql,(2,))
        self.c.execute("UPDATE trades SET closed_ms=2")
        self.c.execute(sql,(2,))

    def test_gap_reconciliation(self):
        from not_service import reconcile_profiles
        self.c.execute("INSERT INTO profiles(minute,volume_poc,delta_poc,delta,buy,sell,state,suspended_ms) VALUES (0,10,10,1,1,0,'SUSPENDED',60000),(1,20,20,1,1,0,'SUSPENDED',60000)")
        self.c.execute("INSERT INTO candles VALUES ('1',60000,10,11,9,10,1),('1',120000,10,11,9,10,1)")
        from psycopg.rows import dict_row
        self.c.row_factory=dict_row
        reconcile_profiles(self.c,120000)
        rows=self.c.execute("SELECT state FROM profiles ORDER BY minute").fetchall()
        self.assertEqual([x["state"] for x in rows],["TOUCHED","OPEN"])
