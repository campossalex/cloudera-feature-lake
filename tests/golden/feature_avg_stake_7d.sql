-- Feature avg_stake_7d of fluss.betting.player_feature_store (wizard mode)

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

SET 'pipeline.name' = 'fl-player_feature_store-avg_stake_7d';

EXECUTE STATEMENT SET
BEGIN

INSERT INTO fluss.betting.player_feature_store (player_id, avg_stake_7d)
SELECT player_id, avg_stake_7d
FROM (
  SELECT
    player_id,
    event_ts,
    CAST(AVG(amount) OVER (
        PARTITION BY player_id ORDER BY event_ts
        RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND CURRENT ROW
      ) AS DOUBLE) AS avg_stake_7d
  FROM bets_history
)
WHERE event_ts > CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) - INTERVAL '7' DAY;

INSERT INTO fluss.betting.player_feature_store (player_id, avg_stake_7d)
SELECT player_id, CAST(NULL AS DOUBLE)
FROM (
  SELECT player_id, window_end
  FROM TABLE(HOP(TABLE bets_history, DESCRIPTOR(event_ts), INTERVAL '1' HOUR, INTERVAL '8' DAY))
  GROUP BY player_id, window_start, window_end
  HAVING MAX(event_ts) <= window_end - INTERVAL '7' DAY
)
WHERE window_end > CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) - INTERVAL '2' HOUR;

END;
