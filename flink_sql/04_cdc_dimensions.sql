-- ============================================================
-- Step 4 – CDC dimensions (Pipeline 1, part 1)
--
-- One streaming job. Streams player and wallet dimensions from PostgreSQL into the
-- Fluss feature store via the postgres-cdc connector.
--
-- Run this BEFORE 05_feature_calculations.sql: it populates the dimension columns
-- (kyc_tier, balance, lifetime_deposits) that sit next to the features in each row.
--
-- On first run this takes a full snapshot of both PostgreSQL tables (port ${PG_PORT})
-- before any row reaches Fluss. Snapshot size is set by num_players in
-- datagen/configuration/configuration.ini.
--
-- The INSERT names only the columns this job owns: Fluss updates just those columns
-- and leaves the rest of the row untouched.
-- ============================================================


-- ── Job A: CDC dimensions ─────────────────────────────────────────────────────
-- Fires on every change to players or player_wallets tables.
-- Writes ONLY the dimension columns. A player with no bet yet has NULL windowed
-- features, which the readers (06's COALESCEs, the inference service's _f()) treat as
-- their defaults. Writing zeros here instead would wipe live features: the windowed
-- jobs update per event, so a zero from a wallet change (or this job's snapshot
-- finishing after bets started) would stick until the player's next event.

SET 'pipeline.name' = 'jobA-cdc-dimensions';

INSERT INTO fluss.betting.player_feature_store (
  player_id,
  kyc_tier, balance, lifetime_deposits,
  last_updated_at
)
SELECT
  p.player_id,
  p.kyc_tier,
  w.balance,
  w.lifetime_deposits,
  CURRENT_TIMESTAMP           AS last_updated_at
FROM players_cdc AS p
JOIN player_wallets_cdc AS w ON p.player_id = w.player_id;
