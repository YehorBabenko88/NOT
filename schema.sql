CREATE TABLE IF NOT EXISTS candles (
 tf text NOT NULL, start_ms bigint NOT NULL, o numeric NOT NULL,h numeric NOT NULL,l numeric NOT NULL,c numeric NOT NULL,v numeric NOT NULL,
 PRIMARY KEY(tf,start_ms));
CREATE TABLE IF NOT EXISTS history_cursor(tf text PRIMARY KEY, next_ms bigint NOT NULL);
CREATE TABLE IF NOT EXISTS ticks (
 id text PRIMARY KEY, ts bigint NOT NULL, p numeric NOT NULL CHECK(p>0), q numeric NOT NULL CHECK(q>0), side text NOT NULL CHECK(side IN ('Buy','Sell')));
CREATE INDEX IF NOT EXISTS ticks_ts ON ticks(ts);
CREATE TABLE IF NOT EXISTS clusters (
 minute bigint NOT NULL, p numeric NOT NULL, buy numeric NOT NULL,sell numeric NOT NULL,PRIMARY KEY(minute,p));
CREATE TABLE IF NOT EXISTS profiles (
 minute bigint PRIMARY KEY, volume_poc numeric NOT NULL,delta_poc numeric NOT NULL,delta numeric NOT NULL,buy numeric NOT NULL,sell numeric NOT NULL,
 state text NOT NULL CHECK(state IN ('OPEN','TOUCHED','UNKNOWN','USED','SUSPENDED')), touched_ms bigint, suspended_ms bigint);
CREATE INDEX IF NOT EXISTS profiles_open ON profiles(delta_poc) WHERE state='OPEN';
CREATE TABLE IF NOT EXISTS trades (
 id bigserial PRIMARY KEY, source_minute bigint NOT NULL UNIQUE REFERENCES profiles(minute), opened_ms bigint NOT NULL, direction integer NOT NULL CHECK(direction IN (-1,1)),
 entry numeric NOT NULL,target numeric NOT NULL,stop numeric NOT NULL,potential numeric NOT NULL,notional numeric NOT NULL,
 fee numeric NOT NULL, slip numeric NOT NULL, funding numeric NOT NULL DEFAULT 0, funding_at bigint, context jsonb NOT NULL DEFAULT '{}'::jsonb,
 closed_ms bigint, exit numeric,reason text,gain numeric);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_trade ON trades ((1)) WHERE closed_ms IS NULL;
CREATE TABLE IF NOT EXISTS settings(key text PRIMARY KEY, value text NOT NULL);
INSERT INTO settings VALUES ('paused','false'),('status','STARTING') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS gaps(id bigserial PRIMARY KEY, ts bigint NOT NULL, reason text NOT NULL);
CREATE TABLE IF NOT EXISTS analytics(tf text PRIMARY KEY, start_ms bigint NOT NULL, data jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS levels(tf text NOT NULL, source_ms bigint NOT NULL, kind text NOT NULL, price numeric NOT NULL, PRIMARY KEY(tf,source_ms,kind));
CREATE INDEX IF NOT EXISTS levels_price ON levels(price);

ALTER TABLE profiles ADD COLUMN IF NOT EXISTS suspended_ms bigint;
ALTER TABLE profiles DROP CONSTRAINT IF EXISTS profiles_state_check;
ALTER TABLE profiles ADD CONSTRAINT profiles_state_check CHECK(state IN ('OPEN','TOUCHED','UNKNOWN','USED','SUSPENDED'));
ALTER TABLE trades ADD COLUMN IF NOT EXISTS funding_at bigint;
ALTER TABLE trades ADD COLUMN IF NOT EXISTS context jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS history_gaps(tf text NOT NULL,start_ms bigint NOT NULL,end_ms bigint NOT NULL,missing_count integer NOT NULL,checked_ms bigint NOT NULL,PRIMARY KEY(tf,start_ms,end_ms));
ALTER TABLE trades ADD COLUMN IF NOT EXISTS unmonitored_ms bigint;
