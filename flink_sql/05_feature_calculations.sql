-- ============================================================
-- Step 5 – Feature calculations
--
-- Three streaming jobs, one per live feature:
--   jobB1-bet-velocity    bets_last_10min       (bets)
--   jobC2-loss-streak     current_loss_streak   (bet_settlements)
--   jobD-geo-mismatches   geo_mismatches_15min  (login_events)
-- The fourth feature, avg_stake_7d, is added later from lake history: 08_.
--
-- Run 03_ingest_to_fluss.sql (complete mode) and 04_cdc_dimensions.sql first.
--
-- Every job reads its events through a temporary view per table, defined at the top of
-- each job's section. As written here (complete mode) it reads the Fluss log table:
--
--   CREATE TEMPORARY VIEW IF NOT EXISTS bets_live AS
--   SELECT *, PROCTIME() AS proc_time
--   FROM fluss.betting.bets /*+ OPTIONS('scan.startup.mode' = 'latest') */;
--
-- SIMPLE MODE has no Fluss log tables: the jobs read the Kafka topics directly.
-- install.sh --simple (scripts/kafka-sources.sh) and the SQL editor swap that one FROM
-- line, and only that one, for the Kafka table of 01, from its latest offset:
--
--   FROM bets_kafka /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */;
--
-- 'latest' is essential. Without it a streaming read of a tiered Fluss table is a
-- UNION READ: the whole history from Iceberg first, then the live log. These windows
-- run on processing time, so replayed history would all count as "now". A feature that
-- SHOULD start from history (08_add_feature_avg_stake.sql) reads the table without the
-- hint, on event time.
--
-- The views exist because a hint cannot sit inside HOP(TABLE ...): the window TVF takes
-- a table or view name only. proc_time is added there too, since Fluss tables carry no
-- computed columns.
--
-- Features update PER EVENT. Each windowed job (B1, D) is one STATEMENT SET with two
-- INSERTs into the same columns, so it is still one Flink job:
--
--   1. Per-event: an OVER window on processing time, one row per incoming event,
--      aggregating the player's last N minutes.
--   2. Reset: an OVER window only fires when the player acts, so it never brings a
--      feature back down by itself. A HOP window (slide 10 s, size 2×N) writes the
--      default value (0) for every player whose latest event is older than N minutes.
--
-- Each INSERT names only the columns it owns: Fluss updates only those columns, leaving
-- all others in the row untouched. That is what lets the jobs write one row concurrently.
-- ============================================================


-- ── Job B1: Bet velocity — per-event OVER 10 min + reset ────────────────────
-- bets_last_10min > 8 = likely bot (FRAUD_HIGH / BOT_VELOCITY). Updates on every bet.
-- Reset: players with no bet in the last 10 min (but one in the last 20) → 0.

CREATE TEMPORARY VIEW IF NOT EXISTS bets_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bets /*+ OPTIONS('scan.startup.mode' = 'latest') */;

SET 'pipeline.name' = 'jobB1-bet-velocity';

EXECUTE STATEMENT SET
BEGIN

INSERT INTO fluss.betting.player_feature_store (player_id, bets_last_10min, last_updated_at)
SELECT
  player_id,
  CAST(COUNT(*) OVER w AS BIGINT) AS bets_last_10min,
  event_ts                        AS last_updated_at
FROM bets_live
WINDOW w AS (
  PARTITION BY player_id ORDER BY proc_time
  RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW
);

INSERT INTO fluss.betting.player_feature_store (player_id, bets_last_10min, last_updated_at)
SELECT player_id, CAST(0 AS BIGINT), window_end
FROM TABLE(HOP(TABLE bets_live, DESCRIPTOR(event_ts), INTERVAL '10' SECONDS, INTERVAL '20' MINUTE))
GROUP BY player_id, window_start, window_end
HAVING MAX(event_ts) <= window_end - INTERVAL '10' MINUTE;

END;


-- ── Job C2: Loss streak — MATCH_RECOGNIZE ────────────────────────────────────
-- Event-driven: fires after each completed losing streak.
-- current_loss_streak >= 6 triggers the RG cooling-off alert (RG_ALERT / LOSS_STREAK).

CREATE TEMPORARY VIEW IF NOT EXISTS bet_settlements_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bet_settlements /*+ OPTIONS('scan.startup.mode' = 'latest') */;

SET 'pipeline.name' = 'jobC2-loss-streak';

INSERT INTO fluss.betting.player_feature_store (player_id, current_loss_streak, last_updated_at)
SELECT
  player_id,
  CAST(streak_length AS BIGINT) AS current_loss_streak,
  last_event_ts                 AS last_updated_at
FROM bet_settlements_live
MATCH_RECOGNIZE (
  PARTITION BY player_id
  ORDER BY     event_ts
  MEASURES
    COUNT(L.player_id) AS streak_length,
    LAST(L.event_ts)   AS last_event_ts
  ONE ROW PER MATCH
  -- SKIP PAST LAST ROW: each completed streak emits exactly once (no overlapping re-matches).
  AFTER MATCH SKIP PAST LAST ROW
  -- W is mandatory (not W?) so L+ is never the last element (greedy-quantifier error).
  -- Trade-off: the feature updates only when the streak ends (a win/void follows).
  PATTERN (L+ W)
  DEFINE
    L AS outcome = 'loss',
    W AS outcome <> 'loss'
) AS mr;


-- ── Job D: Geo mismatches — per-event OVER 15 min + reset ───────────────────
-- geo_mismatches_15min > 1 = same account in multiple countries within 15 min
-- (FRAUD_HIGH / GEO_MISMATCH). Updates on every login.
-- Reset: players with no login in the last 15 min (but one in the last 30) → 0.

CREATE TEMPORARY VIEW IF NOT EXISTS login_events_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.login_events /*+ OPTIONS('scan.startup.mode' = 'latest') */;

SET 'pipeline.name' = 'jobD-geo-mismatches';

EXECUTE STATEMENT SET
BEGIN

INSERT INTO fluss.betting.player_feature_store (player_id, geo_mismatches_15min, last_updated_at)
SELECT
  player_id,
  CAST(COUNT(DISTINCT country) OVER w AS BIGINT) AS geo_mismatches_15min,
  event_ts                                       AS last_updated_at
FROM login_events_live
WINDOW w AS (
  PARTITION BY player_id ORDER BY proc_time
  RANGE BETWEEN INTERVAL '15' MINUTE PRECEDING AND CURRENT ROW
);

INSERT INTO fluss.betting.player_feature_store (player_id, geo_mismatches_15min, last_updated_at)
SELECT player_id, CAST(0 AS BIGINT), window_end
FROM TABLE(HOP(TABLE login_events_live, DESCRIPTOR(event_ts), INTERVAL '10' SECONDS, INTERVAL '30' MINUTE))
GROUP BY player_id, window_start, window_end
HAVING MAX(event_ts) <= window_end - INTERVAL '15' MINUTE;

END;
