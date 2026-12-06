-- CDC prerequisites for PostgreSQL Flink connector.
-- Run by bin/postgres.sh after the schema DDL, connected to `betting`. Idempotent.
-- Creates the publication and the CDC user the postgres-cdc sources use.

-- Replication user
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'cdc_user') THEN
    CREATE ROLE cdc_user WITH LOGIN REPLICATION PASSWORD 'admin1';
  END IF;
END $$;

GRANT CONNECT ON DATABASE betting TO cdc_user;
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO cdc_user;

-- Publication for all tables Flink CDC needs
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'betting_pub') THEN
    CREATE PUBLICATION betting_pub FOR TABLE players, player_wallets;
  END IF;
END $$;

-- No replication slots here: each Flink CDC job creates its own (the postgres-cdc
-- connector does it on first start). The feature-store app names them per job and source
-- (fl_<source>_<job>_<hash>), since PostgreSQL allows one reader per slot. A slot whose
-- job is deleted keeps WAL: drop it with
--   SELECT pg_drop_replication_slot('<name>');   (see SELECT * FROM pg_replication_slots)
