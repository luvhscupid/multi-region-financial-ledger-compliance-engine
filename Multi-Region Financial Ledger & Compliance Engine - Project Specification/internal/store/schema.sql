-- PostgreSQL is the only source of truth. Lose Redis and duplicates get slower
-- answers; the balances stay right, because every rule that protects money is
-- a constraint in this file and not a promise made by application code.

-- One row per event, ever. This primary key is the real idempotency lock.
CREATE TABLE IF NOT EXISTS events (
  account_id      text NOT NULL,
  event_id        text NOT NULL,
  payment_id      text NOT NULL,
  type            text NOT NULL,
  fingerprint     text NOT NULL,
  status          text NOT NULL CHECK (status IN ('APPLIED','HELD','REJECTED','UNRESOLVED')),
  result          text NOT NULL DEFAULT '',
  payload         bytea NOT NULL,
  traceparent     text NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
  hold_expires_at timestamptz,
  PRIMARY KEY (account_id, event_id)
);
-- The hold-and-reconcile buffer is just the HELD rows of that table.
CREATE INDEX IF NOT EXISTS events_held ON events (account_id, payment_id) WHERE status = 'HELD';
CREATE INDEX IF NOT EXISTS events_expiry ON events (hold_expires_at) WHERE status = 'HELD';

CREATE TABLE IF NOT EXISTS payments (
  account_id      text NOT NULL,
  payment_id      text NOT NULL,
  state           text NOT NULL CHECK (state IN ('CREATED','SETTLED','REFUNDED')),
  -- Kept apart from state: the money can be settled while the paperwork is not.
  standing        text NOT NULL DEFAULT 'OK' CHECK (standing IN ('OK','PENDING_RECONCILIATION')),
  risk            text NOT NULL DEFAULT 'NORMAL' CHECK (risk IN ('NORMAL','HIGH_COMPLIANCE_RISK')),
  amount          bigint NOT NULL CHECK (amount > 0),
  currency        text NOT NULL,
  billing_country text NOT NULL,
  customer_ip     text NOT NULL,
  PRIMARY KEY (account_id, payment_id)
);
CREATE INDEX IF NOT EXISTS payments_open ON payments (account_id) WHERE standing <> 'OK';

CREATE TABLE IF NOT EXISTS ledger_entries (
  -- Random on purpose. SERIALIZABLE watches index PAGES, not only rows. With
  -- counting-up IDs all new entries share the last page, so payments that have
  -- nothing to do with each other look like conflicts and get retried.
  id          uuid DEFAULT gen_random_uuid() PRIMARY KEY,
  account_id  text NOT NULL,
  event_id    text NOT NULL,
  payment_id  text NOT NULL,
  kind        text NOT NULL CHECK (kind IN ('SETTLEMENT','REFUND')),
  status      text NOT NULL DEFAULT 'POSTED' CHECK (status = 'POSTED'),
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (account_id, event_id),          -- one event posts at most once
  UNIQUE (account_id, payment_id, kind)   -- one payment settles at most once,
                                          -- even under two different event IDs
);

CREATE TABLE IF NOT EXISTS journal_postings (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  ledger_entry_id uuid NOT NULL REFERENCES ledger_entries (id),
  ledger_account  text NOT NULL,
  currency        text NOT NULL,
  amount          bigint NOT NULL,        -- minor units; integers cannot drift
  direction       text NOT NULL,
  -- The spec's sample stores the sign AND the direction. Two copies of one
  -- fact can disagree, so the database refuses rows where they do.
  CHECK ((direction = 'DEBIT' AND amount < 0) OR (direction = 'CREDIT' AND amount > 0))
);
CREATE INDEX IF NOT EXISTS postings_entry ON journal_postings (ledger_entry_id);
CREATE INDEX IF NOT EXISTS postings_account ON journal_postings (ledger_account);

-- Running balance per CUSTOMER account only. A row for the shared revenue
-- account would be touched by every payment and make them all queue up behind
-- it; that balance is a SUM over postings when someone needs it.
CREATE TABLE IF NOT EXISTS account_balances (
  account_id text NOT NULL,
  currency   text NOT NULL,
  balance    bigint NOT NULL,
  version    bigint NOT NULL,             -- +1 per posting: detects lost updates
  PRIMARY KEY (account_id, currency)
);

-- Append-only and hash-chained per account: each row's hash covers the hash
-- before it, so editing or removing an old row breaks every later one.
CREATE TABLE IF NOT EXISTS compliance_audit (
  account_id text NOT NULL,
  seq        bigint NOT NULL,
  record     text NOT NULL,
  prev_hash  text NOT NULL,
  hash       text NOT NULL,
  PRIMARY KEY (account_id, seq)
);

-- Written in the same transaction as the ledger entry (an "outbox"). If the
-- entry exists, so does the work that has to follow it.
CREATE TABLE IF NOT EXISTS sagas (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  account_id  text NOT NULL,
  event_id    text NOT NULL,
  payment_id  text NOT NULL,
  status      text NOT NULL DEFAULT 'RUNNING'
              CHECK (status IN ('RUNNING','COMPENSATING','COMPENSATED','NOTIFY_FAILED','COMPLETED',
                                'CLOSING','CLOSED')),  -- an operator discarded the failure
  step        int  NOT NULL DEFAULT 0,    -- next step to run
  attempts    int  NOT NULL DEFAULT 0,
  run         int  NOT NULL DEFAULT 1,    -- +1 each time an operator replays it
  last_error  text NOT NULL DEFAULT '',
  traceparent text NOT NULL,
  next_run_at timestamptz NOT NULL DEFAULT now(),
  lease_until timestamptz NOT NULL DEFAULT '-infinity',
  lease_token bigint NOT NULL DEFAULT 0,  -- +1 per claim; stale runners lose
  UNIQUE (account_id, event_id)
);
CREATE INDEX IF NOT EXISTS sagas_due ON sagas (next_run_at) WHERE status IN ('RUNNING','COMPENSATING','CLOSING');

CREATE TABLE IF NOT EXISTS dlq (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  queue       text NOT NULL CHECK (queue IN ('main_dlq','manual_intervention')),
  reason      text NOT NULL,
  detail      text NOT NULL,
  stack       text NOT NULL DEFAULT '',
  payload     bytea NOT NULL,
  saga_id     bigint REFERENCES sagas (id),
  traceparent text NOT NULL,
  dedupe_key  text NOT NULL,
  seen        int NOT NULL DEFAULT 1,
  created_at  timestamptz NOT NULL DEFAULT now(),
  status      text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN','REPLAYED','DISCARDED')),
  operator    text,
  rationale   text,
  resolved_at timestamptz,
  CHECK (status = 'OPEN' OR (operator <> '' AND resolved_at IS NOT NULL)),
  CHECK (status <> 'DISCARDED' OR length(trim(coalesce(rationale, ''))) >= 10)
);
-- The same poison pill sent 1,000 times is one open item with seen = 1000.
CREATE UNIQUE INDEX IF NOT EXISTS dlq_open ON dlq (dedupe_key) WHERE status = 'OPEN';

-- Balanced or nothing. Deferred to COMMIT, because the first leg of an entry
-- is always unbalanced until the second one arrives.
CREATE OR REPLACE FUNCTION assert_entry_balanced() RETURNS trigger LANGUAGE plpgsql
-- A sequential scan would mark the whole table as read and conflict with every
-- other payment, so this lookup must use the index even while the table is small.
SET enable_seqscan = off AS $$
DECLARE entry uuid; legs int;
BEGIN
  IF TG_TABLE_NAME = 'ledger_entries' THEN entry := NEW.id; ELSE entry := NEW.ledger_entry_id; END IF;
  SELECT count(*) INTO legs FROM journal_postings WHERE ledger_entry_id = entry;
  IF legs < 2 OR EXISTS (SELECT 1 FROM journal_postings WHERE ledger_entry_id = entry
                         GROUP BY currency HAVING sum(amount) <> 0) THEN
    RAISE EXCEPTION 'ledger entry % is not balanced', entry USING ERRCODE = 'check_violation';
  END IF;
  -- xmin is the transaction that wrote the row. An entry gets all its legs in the
  -- transaction that made it. Later ones would rewrite history, balanced or not.
  IF NOT EXISTS (SELECT 1 FROM ledger_entries WHERE id = entry AND xmin = pg_current_xact_id()::xid) THEN
    RAISE EXCEPTION 'ledger entry % is closed; post a new entry instead', entry USING ERRCODE = 'restrict_violation';
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION refuse_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION '% is append-only; post a reversing entry instead', TG_TABLE_NAME
    USING ERRCODE = 'restrict_violation';
END $$;

DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['ledger_entries','journal_postings'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'balanced' AND tgrelid = t::regclass) THEN
      EXECUTE format('CREATE CONSTRAINT TRIGGER balanced AFTER INSERT ON %I DEFERRABLE INITIALLY DEFERRED
                      FOR EACH ROW EXECUTE FUNCTION assert_entry_balanced()', t);
    END IF;
  END LOOP;
  FOREACH t IN ARRAY ARRAY['ledger_entries','journal_postings','compliance_audit'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'append_only' AND tgrelid = t::regclass) THEN
      EXECUTE format('CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON %I
                      FOR EACH STATEMENT EXECUTE FUNCTION refuse_change()', t);
    END IF;
  END LOOP;
END $$;
