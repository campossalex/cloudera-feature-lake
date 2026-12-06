-- Feature geo_mismatches_15min of fluss.betting.player_feature_store (wizard mode)

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

-- source login_events (kafka, json)
CREATE TEMPORARY VIEW login_events_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.login_events /*+ OPTIONS('scan.startup.mode' = 'latest') */;

CREATE TEMPORARY VIEW login_events_history AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.login_events;

SET 'pipeline.name' = 'fl-player_feature_store-geo_mismatches_15min';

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
FROM TABLE(HOP(TABLE login_events_live, DESCRIPTOR(event_ts), INTERVAL '10' SECOND, INTERVAL '30' MINUTE))
GROUP BY player_id, window_start, window_end
HAVING MAX(event_ts) <= window_end - INTERVAL '15' MINUTE;

END;
