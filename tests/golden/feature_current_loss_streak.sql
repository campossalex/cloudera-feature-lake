-- Feature current_loss_streak of fluss.betting.player_feature_store (sql mode)

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

-- source bet_settlements (kafka, avro)
CREATE TEMPORARY VIEW bet_settlements_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bet_settlements /*+ OPTIONS('scan.startup.mode' = 'latest') */;

CREATE TEMPORARY VIEW bet_settlements_history AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.bet_settlements;

SET 'pipeline.name' = 'fl-player_feature_store-current_loss_streak';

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
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (L+ W)
  DEFINE
    L AS outcome = 'loss',
    W AS outcome <> 'loss'
) AS mr;
