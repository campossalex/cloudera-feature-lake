-- ============================================================
-- Step 2 – Create the online feature store
--
-- Run after 01_sources_and_catalogs.sql. Both modes.
--
--   player_feature_store        a PRIMARY-KEY table in fluss.betting: one row per
--                               player, the online feature store. Not tiered: it is
--                               current state only.
--
-- The event LOG tables (fluss.betting.bets, ...) exist in complete mode only, and are
-- created with the ingest job that fills them: 03_ingest_to_fluss.sql. In simple mode
-- the feature jobs read the Kafka topics directly.
--
-- Four features. Three are live from the start (05_), the fourth is added later from
-- lake history (08_):
--   bets_last_10min       bet velocity, 10-min window          → FRAUD_HIGH
--   geo_mismatches_15min  distinct login countries, 15 min    → FRAUD_HIGH
--   current_loss_streak   consecutive losses (MATCH_RECOGNIZE) → RG_ALERT
--   avg_stake_7d          7-day average stake (08_)           → STAKE_SPIKE
-- ============================================================


-- ── Online feature store ──────────────────────────────────────────────────────
-- One row per player. Each job writes only its own columns (partial updates), so the
-- feature jobs and the CDC job share the row without overwriting each other.

CREATE TABLE IF NOT EXISTS fluss.betting.player_feature_store (
  player_id            STRING,

  -- Fraud / bot detection (per event, 10-min OVER window)
  bets_last_10min      BIGINT,

  -- Fraud / multi-accounting (per event, 15-min OVER window)
  geo_mismatches_15min BIGINT,

  -- Responsible gambling: loss streak (event-driven, MATCH_RECOGNIZE)
  current_loss_streak  BIGINT,

  -- Dimensions from CDC (context, not used by the rules)
  kyc_tier             STRING,
  balance              DECIMAL(14,2),
  lifetime_deposits    DECIMAL(14,2),

  last_updated_at      TIMESTAMP(3),

  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'bucket.num' = '4'
);
