-- Materialize source bet_settlements into fluss.betting.bet_settlements

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

CREATE TEMPORARY TABLE src_bet_settlements (
  settlement_id STRING,
  bet_id STRING,
  player_id STRING,
  outcome STRING,
  stake DECIMAL(12,2),
  payout_amount DECIMAL(12,2),
  event_ts TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector'                    = 'kafka',
  'topic'                        = 'bet_settlements',
  'properties.bootstrap.servers' = 'kafka.example:9092',
  'properties.group.id'          = 'feature-lake.fl-ingest-bet_settlements',
  'scan.startup.mode'            = 'earliest-offset',
  'format'                       = 'avro-confluent',
  'avro-confluent.url'           = 'http://sr.example:7788/api/v1/confluent',
  'avro-confluent.subject'       = 'bet_settlements-value'
);

SET 'pipeline.name' = 'fl-ingest-bet_settlements';

INSERT INTO fluss.betting.bet_settlements
SELECT settlement_id, bet_id, player_id, outcome, stake, payout_amount, event_ts
FROM src_bet_settlements /*+ OPTIONS('scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest') */;

CREATE TABLE IF NOT EXISTS fluss.betting.bet_settlements (
  settlement_id STRING,
  bet_id STRING,
  player_id STRING,
  outcome STRING,
  stake DECIMAL(12,2),
  payout_amount DECIMAL(12,2),
  event_ts TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'bucket.num'               = '4',
  'bucket.key'               = 'player_id',
  'table.datalake.enabled'   = 'true',
  'table.datalake.freshness' = '30s'
);
