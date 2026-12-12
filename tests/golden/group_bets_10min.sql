-- Job group bets_10min of fluss.betting.player_feature_store: bets_last_10min, stake_sum_10min

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

-- source bets (kafka, json)
CREATE TEMPORARY VIEW bets_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bets /*+ OPTIONS('scan.startup.mode' = 'latest') */;

CREATE TEMPORARY VIEW bets_history AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bets;

SET 'pipeline.name' = 'fl-player_feature_store-g-bets_10min';

EXECUTE STATEMENT SET
BEGIN

INSERT INTO fluss.betting.player_feature_store (player_id, bets_last_10min, stake_sum_10min, last_updated_at)
SELECT
  player_id,
  CAST(COUNT(*) OVER w AS BIGINT)           AS bets_last_10min,
  CAST(SUM(amount) OVER w AS DECIMAL(14,2)) AS stake_sum_10min,
  event_ts                                  AS last_updated_at
FROM bets_live
WINDOW w AS (
  PARTITION BY player_id ORDER BY proc_time
  RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW
);

INSERT INTO fluss.betting.player_feature_store (player_id, bets_last_10min, stake_sum_10min, last_updated_at)
SELECT player_id, CAST(0 AS BIGINT), CAST(0 AS DECIMAL(14,2)), window_end
FROM TABLE(HOP(TABLE bets_live, DESCRIPTOR(event_ts), INTERVAL '10' SECOND, INTERVAL '20' MINUTE))
GROUP BY player_id, window_start, window_end
HAVING MAX(event_ts) <= window_end - INTERVAL '10' MINUTE;

END;
