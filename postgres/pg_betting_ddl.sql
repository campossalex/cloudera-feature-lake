-- PostgreSQL schema of the betting database (port 5433, bin/postgres.sh).
-- Run by bin/postgres.sh as the postgres superuser, connected to `betting`, after it has
-- created the role `root` and the database. Idempotent.
--
-- CDC setup (cdc_user, publication, replication slots) lives in pg_cdc_setup.sql, which
-- runs after this file. Do not add a 'FOR ALL TABLES' publication here: it would satisfy
-- the IF NOT EXISTS guard there and leave an unused slot pinning WAL.

-- Player profiles — CDC source table
CREATE TABLE IF NOT EXISTS public.players (
  player_id         VARCHAR(50)  PRIMARY KEY,
  username          VARCHAR(100) NOT NULL,
  kyc_tier          VARCHAR(20)  NOT NULL DEFAULT 'BASIC',  -- BASIC | STANDARD | ENHANCED
  registration_date DATE         NOT NULL,
  country           VARCHAR(10)  NOT NULL
);

ALTER TABLE public.players OWNER TO root;

-- Player wallets — CDC source table (balance updated by settlement payouts)
CREATE TABLE IF NOT EXISTS public.player_wallets (
  player_id            VARCHAR(50)   PRIMARY KEY REFERENCES public.players(player_id),
  balance              DECIMAL(14,2) NOT NULL DEFAULT 0.00,
  lifetime_deposits    DECIMAL(14,2) NOT NULL DEFAULT 0.00,
  lifetime_withdrawals DECIMAL(14,2) NOT NULL DEFAULT 0.00,
  updated_at           TIMESTAMP     NOT NULL DEFAULT NOW()
);

ALTER TABLE public.player_wallets OWNER TO root;

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO root;
