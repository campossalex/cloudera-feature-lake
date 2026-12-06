-- ============================================================
-- Step 6 – Real-time inference
--
--   fluss.betting.bets (Fluss log table, fed from Kafka by 03_)
--       │
--       │  temporal lookup join  ← fluss.betting.player_feature_store
--       ▼
--   enriched subquery  (feature vector attached to each incoming bet)
--       │
--       │  rule-based risk scoring
--       ▼
--   risk_scores (Kafka)   +   risk_score_log (PostgreSQL :5433, read by Grafana)
--
-- The temporal lookup join reads the feature store at the processing time of each bet:
-- the point-in-time correctness an online feature store provides.
--
-- Rules:
--   FRAUD_HIGH  bets_last_10min > 8 (BOT_VELOCITY) or geo_mismatches_15min > 1 (GEO_MISMATCH)
--   RG_ALERT    current_loss_streak >= 6 (LOSS_STREAK)
--   NORMAL      no rule triggered
-- STAKE_SPIKE (avg_stake_7d) arrives with the fourth feature, in 08_.
-- ============================================================


-- ── Rule-based scoring → Kafka topic 'risk_scores' ───────────────────────────
-- 'latest' for the same reason as the feature jobs (05_): a union read would re-score
-- the whole Iceberg history first. In simple mode the view reads bets_kafka instead.
CREATE TEMPORARY VIEW IF NOT EXISTS bets_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bets /*+ OPTIONS('scan.startup.mode' = 'latest') */;

SET 'pipeline.name' = 'risk-scoring-kafka';

INSERT INTO risk_scores
SELECT
  bet_id,
  player_id,
  CASE
    -- Fraud: high bet velocity (>8 bets in 10 min) or geo anomaly
    WHEN bets_last_10min > 8 OR geo_mismatches_15min > 1
      THEN 'FRAUD_HIGH'
    -- Responsible gambling: loss streak
    WHEN current_loss_streak >= 6
      THEN 'RG_ALERT'
    ELSE 'NORMAL'
  END AS risk_level,
  -- Comma-separated rule codes for explainability / audit
  REGEXP_REPLACE(
    CONCAT_WS(',',
      CASE WHEN bets_last_10min > 8       THEN 'BOT_VELOCITY' ELSE NULL END,
      CASE WHEN geo_mismatches_15min > 1  THEN 'GEO_MISMATCH' ELSE NULL END,
      CASE WHEN current_loss_streak >= 6  THEN 'LOSS_STREAK'  ELSE NULL END
    ),
  '^,+|,+$|,,+', '') AS risk_reasons,
  event_ts                                     AS event_ts,
  enrichment_lag_ms                            AS enrichment_lag_ms,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))      AS score_time
FROM (
  -- Enrich each incoming bet with the player's current feature vector.
  SELECT
    b.bet_id,
    b.player_id,
    b.amount,
    b.event_ts,
    -- Milliseconds from bet event_ts to Flink processing time
    (CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT) + CAST(EXTRACT(MILLISECOND FROM CURRENT_TIMESTAMP) AS BIGINT)) -
    (CAST(EXTRACT(EPOCH FROM b.event_ts)         * 1000 AS BIGINT) + CAST(EXTRACT(MILLISECOND FROM b.event_ts)         AS BIGINT))
      AS enrichment_lag_ms,
    COALESCE(f.bets_last_10min,      0) AS bets_last_10min,
    COALESCE(f.geo_mismatches_15min, 0) AS geo_mismatches_15min,
    -- Loss streak is event-driven (MATCH_RECOGNIZE fires only on new settlements).
    -- Decay to 0 if the feature row hasn't been updated in 60 min: player stopped betting.
    COALESCE(
      CASE WHEN f.last_updated_at < b.proc_time - INTERVAL '60' MINUTE
           THEN CAST(0 AS BIGINT)
           ELSE f.current_loss_streak
      END, 0
    )                                   AS current_loss_streak
  FROM bets_live AS b
  LEFT JOIN fluss.betting.player_feature_store FOR SYSTEM_TIME AS OF b.proc_time AS f
    ON b.player_id = f.player_id
) AS enriched;


-- ── Risk scores → PostgreSQL (deployed as a separate job) ────────────────────
-- Reads from the risk_scores Kafka topic: no re-computation, no threshold drift.
-- Filters NORMAL out so only actionable alerts reach the audit table.
SET 'pipeline.name' = 'risk-score-log-postgres';

INSERT INTO risk_score_log
SELECT bet_id, player_id, risk_level, risk_reasons,
  CAST(event_ts AS TIMESTAMP),
  enrichment_lag_ms,
  CAST(score_time AS TIMESTAMP)
FROM risk_scores
WHERE risk_level <> 'NORMAL';
