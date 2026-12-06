-- Materialize source bets into fluss.betting.bets

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

CREATE TEMPORARY TABLE src_bets (
  bet_id STRING,
  player_id STRING,
  amount DECIMAL(12,2),
  bet_type STRING,
  sport STRING,
  odds DOUBLE,
  event_time STRING,
  event_ts AS TO_TIMESTAMP(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'bets',
  'properties.bootstrap.servers' = 'kafka.example:9092',
  'properties.group.id'          = 'feature-lake.fl-ingest-bets',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true'
);

SET 'pipeline.name' = 'fl-ingest-bets';

INSERT INTO fluss.betting.bets
SELECT bet_id, player_id, amount, bet_type, sport, odds, event_ts
FROM src_bets /*+ OPTIONS('scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest') */;

CREATE TABLE IF NOT EXISTS fluss.betting.bets (
  bet_id STRING,
  player_id STRING,
  amount DECIMAL(12,2),
  bet_type STRING,
  sport STRING,
  odds DOUBLE,
  event_ts TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'bucket.num'               = '4',
  'bucket.key'               = 'player_id',
  'table.datalake.enabled'   = 'true',
  'table.datalake.freshness' = '30s'
);
