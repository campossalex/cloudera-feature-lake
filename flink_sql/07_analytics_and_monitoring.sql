-- ============================================================
-- Step 7 – Analytics & monitoring queries
--
-- Run these ad-hoc in the SQL editor (http://<node>:8094), which opens a SQL Gateway
-- session with 01_sources_and_catalogs.sql already applied. SELECT-only: no jobs to
-- deploy, nothing here is run by install.sh.
-- ============================================================


-- ── Feature store health ──────────────────────────────────────────────────────

-- How many players have feature vectors?
SELECT COUNT(*) AS players_in_feature_store
FROM fluss.betting.player_feature_store;

-- Spot-check a specific player (replace player_id)
SELECT *
FROM fluss.betting.player_feature_store
WHERE player_id = 'BOT_001';

-- Players currently flagged by at least one rule
SELECT
  player_id,
  bets_last_10min,
  geo_mismatches_15min,
  current_loss_streak,
  kyc_tier,
  last_updated_at
FROM fluss.betting.player_feature_store
WHERE bets_last_10min > 8
   OR geo_mismatches_15min > 1
   OR current_loss_streak >= 6
ORDER BY last_updated_at DESC
LIMIT 20;


-- ── Risk score stream analytics ───────────────────────────────────────────────

-- Risk distribution over last 10 minutes
SELECT
  risk_level,
  COUNT(*) AS cnt,
  window_start,
  window_end
FROM TABLE(TUMBLE(TABLE risk_scores, DESCRIPTOR(score_time), INTERVAL '10' MINUTE))
GROUP BY risk_level, window_start, window_end;

-- Throughput: risk scores per minute
SELECT
  COUNT(*) AS scores_in_window,
  window_start,
  window_end
FROM TABLE(TUMBLE(TABLE risk_scores, DESCRIPTOR(score_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end;


-- ── Iceberg catalog (Hive Metastore + HDFS) ──────────────────────────────────
-- The same Hive Metastore the Fluss tiering service commits to. Not needed for the union
-- read (fluss.betting.bets already includes the tiered history); it is for Iceberg's own
-- features, such as the time travel at the end of this file. Complete mode only.
-- Session-scoped like every catalog: run it once in the session that runs the queries.

CREATE CATALOG iceberg WITH (
  'type'          = 'iceberg',
  'catalog-type'  = 'hive',
  'uri'           = '${HMS_URI}',
  'warehouse'     = '${ICEBERG_WAREHOUSE}',
  'hive-conf-dir' = '/etc/hive/conf'
);

-- The tiered tables are ordinary Iceberg tables in the Hive Metastore database
-- `betting`, so Impala (and Hue) read them too:
--   impala-shell -i <fqdn>:21050 --protocol=hs2 \
--     -q "INVALIDATE METADATA betting.bets; SELECT sport, COUNT(*) FROM betting.bets GROUP BY sport"


-- ── Optional: Cloudera Iceberg REST Catalog (read path) ──────────────────────
-- Only if the Hive Metastore REST Catalog service is enabled in Cloudera Manager
-- (Hive Metastore > Configuration > "Enable REST Catalog Service") and install.sh
-- detected it (ICEBERG_REST_URI in /opt/feature-lake/feature-lake.env). Writes still go
-- through the thrift catalog above; use this one to read, e.g. to build training sets
-- the way an external engine would. bin/training_set.py does the same from pyiceberg.

CREATE CATALOG iceberg_rest WITH (
  'type'         = 'iceberg',
  'catalog-type' = 'rest',
  'uri'          = '${ICEBERG_REST_URI}'
);


-- ── Point-in-time history (the Iceberg tier) ─────────────────────────────────
-- Complete mode only: simple mode has no lake. Reading fluss.betting.bets plainly is a
-- UNION READ (the Iceberg history plus the Fluss tail not yet tiered), so these queries
-- see every event since the pipeline started. `bets$lake` is the Iceberg side alone.
--
-- They run in batch mode: bounded reads that end. Switch back afterwards with
--   SET 'execution.runtime-mode' = 'streaming';

-- Lake vs union read: the lake trails by about one tiering commit, the union read does not.
SET 'execution.runtime-mode' = 'batch';
SELECT
  (SELECT COUNT(*) FROM fluss.betting.`bets$lake`) AS bets_in_iceberg,
  (SELECT COUNT(*) FROM fluss.betting.bets)        AS bets_union_read,
  (SELECT MAX(event_ts) FROM fluss.betting.`bets$lake`) AS iceberg_up_to,
  (SELECT MAX(event_ts) FROM fluss.betting.bets)        AS union_up_to;

-- Point-in-time training set: every bet, with the features AS THEY STOOD when it was
-- placed (only earlier events counted: no leakage from the future), and its outcome as
-- the label.
--   ORDER BY a BIGINT of epoch seconds, not event_ts: in batch mode Flink 1.20 fails to
--   compile a RANGE ... INTERVAL window over a TIMESTAMP. Second precision is plenty.
SET 'execution.runtime-mode' = 'batch';
SELECT
  b.bet_id,
  b.player_id,
  b.event_ts,
  b.amount,
  COUNT(*)      OVER w10 - 1                       AS bets_prev_10min,
  (SUM(b.amount) OVER w7d - b.amount)
    / NULLIF(COUNT(*) OVER w7d - 1, 0)             AS avg_stake_prev_7d,
  s.outcome                                        AS label
FROM (
  SELECT *, UNIX_TIMESTAMP(DATE_FORMAT(event_ts, 'yyyy-MM-dd HH:mm:ss')) AS ts_s
  FROM fluss.betting.bets
) AS b
LEFT JOIN fluss.betting.bet_settlements AS s ON s.bet_id = b.bet_id
WINDOW
  w10 AS (PARTITION BY b.player_id ORDER BY b.ts_s RANGE BETWEEN 600    PRECEDING AND CURRENT ROW),
  w7d AS (PARTITION BY b.player_id ORDER BY b.ts_s RANGE BETWEEN 604800 PRECEDING AND CURRENT ROW)
LIMIT 100;

-- Iceberg snapshots: one per tiering commit. Pick a committed_at to travel back to.
SET 'execution.runtime-mode' = 'batch';
SELECT snapshot_id, committed_at, operation
FROM fluss.betting.`bets$lake$snapshots`
ORDER BY committed_at DESC;

-- Time travel: the table exactly as it was at a past instant, through the Iceberg
-- catalog (create it first in this session, see above). as-of-timestamp is epoch
-- milliseconds and must be a literal: replace it with a moment after the first snapshot
-- (or use 'snapshot-id' = '<id from above>' instead).
-- Get the value with: SELECT UNIX_TIMESTAMP() * 1000 - 600000;   -- 10 minutes ago
SET 'execution.runtime-mode' = 'batch';
SELECT COUNT(*) AS bets, MAX(event_ts) AS up_to
FROM iceberg.betting.bets /*+ OPTIONS('as-of-timestamp' = '1793300000000') */;
