-- Materialize source login_events into fluss.betting.login_events

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

CREATE TEMPORARY TABLE src_login_events (
  event_id STRING,
  player_id STRING,
  session_id STRING,
  device_type STRING,
  ip_address STRING,
  country STRING,
  event_time STRING,
  event_ts AS TO_TIMESTAMP(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'login_events',
  'properties.bootstrap.servers' = 'kafka.example:9092',
  'properties.group.id'          = 'feature-lake.fl-ingest-login_events',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true'
);

SET 'pipeline.name' = 'fl-ingest-login_events';

INSERT INTO fluss.betting.login_events
SELECT event_id, player_id, session_id, device_type, ip_address, country, event_ts
FROM src_login_events /*+ OPTIONS('scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest') */;

CREATE TABLE IF NOT EXISTS fluss.betting.login_events (
  event_id STRING,
  player_id STRING,
  session_id STRING,
  device_type STRING,
  ip_address STRING,
  country STRING,
  event_ts TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'bucket.num'               = '4',
  'bucket.key'               = 'player_id',
  'table.datalake.enabled'   = 'true',
  'table.datalake.freshness' = '30s'
);
