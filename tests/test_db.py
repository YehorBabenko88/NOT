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
        self.c.execute("INSERT INTO profiles VALUES (1,1,1,1,1,0,'OPEN',NULL),(2,1,1,1,1,0,'OPEN',NULL)")
        sql="INSERT INTO trades(source_minute,opened_ms,direction,entry,target,stop,potential,notional,fee,slip) VALUES (%s,1,1,1,2,.97,.99,100,.00055,.0002)"
        self.c.execute(sql,(1,))
        with self.assertRaises(UniqueViolation):self.c.execute(sql,(2,))
        self.c.execute("UPDATE trades SET closed_ms=2")
        self.c.execute(sql,(2,))
