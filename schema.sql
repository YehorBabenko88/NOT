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

-- Audit quality is explicit; existing rows are not retroactively called verified.
ALTER TABLE trades ADD COLUMN IF NOT EXISTS exit_quality text NOT NULL DEFAULT 'LEGACY';
ALTER TABLE trades ADD COLUMN IF NOT EXISTS funding_quality text NOT NULL DEFAULT 'NONE';
ALTER TABLE ticks ADD COLUMN IF NOT EXISTS seq bigint;
ALTER TABLE ticks ADD COLUMN IF NOT EXISTS block_trade boolean;
ALTER TABLE ticks ADD COLUMN IF NOT EXISTS rpi boolean;
CREATE TABLE IF NOT EXISTS market_checkpoint (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), ts bigint NOT NULL, trade_id text NOT NULL, price numeric NOT NULL);
CREATE TABLE IF NOT EXISTS rejected_ticks (
 id bigserial PRIMARY KEY, received_ms bigint NOT NULL, trade_id text, event_ms bigint, reason text NOT NULL);
CREATE INDEX IF NOT EXISTS rejected_ticks_received ON rejected_ticks(received_ms);
CREATE TABLE IF NOT EXISTS minute_quality (
 minute bigint PRIMARY KEY, status text NOT NULL, expected_volume numeric, observed_volume numeric,
 block_volume numeric, rpi_volume numeric, trade_count bigint, detail text);
CREATE TABLE IF NOT EXISTS funding_audit (
 trade_id bigint NOT NULL REFERENCES trades(id), settlement_ms bigint NOT NULL, rate numeric NOT NULL,
 mark_proxy numeric NOT NULL, source text NOT NULL, PRIMARY KEY(trade_id,settlement_ms));

CREATE TABLE IF NOT EXISTS poc_research (
 minute bigint PRIMARY KEY, target numeric NOT NULL, reference_close numeric NOT NULL,
 signed_delta numeric NOT NULL, volume numeric NOT NULL, features jsonb NOT NULL,
 first_touch_ms bigint, touch_quality text, censored_ms bigint, censor_reason text,
 max_toward numeric NOT NULL DEFAULT 0, max_away numeric NOT NULL DEFAULT 0,
 last_observed_ms bigint, initial_context jsonb NOT NULL DEFAULT '{}'::jsonb);
CREATE INDEX IF NOT EXISTS poc_research_active ON poc_research(target) WHERE first_touch_ms IS NULL AND censored_ms IS NULL;
CREATE TABLE IF NOT EXISTS minute_features (
 minute bigint PRIMARY KEY, data jsonb NOT NULL, delta numeric NOT NULL, cvd_segment numeric NOT NULL, segment_start bigint NOT NULL);
CREATE INDEX IF NOT EXISTS minute_features_segment ON minute_features(segment_start,minute);

ALTER TABLE trades ADD COLUMN IF NOT EXISTS entry_quality text NOT NULL DEFAULT 'LEGACY';
ALTER TABLE poc_research ADD COLUMN IF NOT EXISTS data_quality text NOT NULL DEFAULT 'MATCH_AT_FINALIZATION';
CREATE INDEX IF NOT EXISTS trades_opened_ms ON trades(opened_ms);
CREATE INDEX IF NOT EXISTS trades_closed_ms ON trades(closed_ms) WHERE closed_ms IS NOT NULL;

-- Durable diagnostics and reports. Higher timeframes never create trade signals.
CREATE TABLE IF NOT EXISTS rollup_audit (
 tf text NOT NULL,start_ms bigint NOT NULL,expected_minutes bigint NOT NULL,observed_minutes bigint NOT NULL,
 status text NOT NULL,derived jsonb NOT NULL,checked_ms bigint NOT NULL,PRIMARY KEY(tf,start_ms));
CREATE TABLE IF NOT EXISTS analytics_history (
 tf text NOT NULL,start_ms bigint NOT NULL,data jsonb NOT NULL,PRIMARY KEY(tf,start_ms));
CREATE TABLE IF NOT EXISTS report_snapshots (
 kind text NOT NULL,asof_ms bigint NOT NULL,data jsonb NOT NULL,PRIMARY KEY(kind,asof_ms));

CREATE OR REPLACE FUNCTION not_verified_minute_entry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.entry_quality='MATCH_AT_ENTRY' THEN
   IF NEW.source_minute % 60000 <> 0 OR NEW.opened_ms < NEW.source_minute+60000
      OR NEW.potential < 0.01 OR NOT EXISTS (
         SELECT 1 FROM profiles p JOIN minute_quality q USING(minute)
         JOIN candles b ON b.tf='1' AND b.start_ms=p.minute
         WHERE p.minute=NEW.source_minute AND p.state='OPEN' AND p.delta_poc=NEW.target AND q.status='MATCH')
   THEN RAISE EXCEPTION 'unverified minute entry' USING ERRCODE='23514';
   END IF;
 END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS not_verified_minute_entry ON trades;
CREATE TRIGGER not_verified_minute_entry BEFORE INSERT ON trades FOR EACH ROW EXECUTE FUNCTION not_verified_minute_entry();
