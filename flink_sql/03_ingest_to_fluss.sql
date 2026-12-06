-- ============================================================
-- Step 3 – Ingest: Kafka topics → Fluss log tables (complete mode only)
--
-- Creates the three Fluss log tables, tiered to Iceberg, and one streaming job that
-- copies the three event topics into them. From here on every feature job reads Fluss,
-- not Kafka, and the Fluss tiering service (YARN app fluss-tiering-service) copies the
-- same tables on to Iceberg: the history a new feature is rebuilt from (08_) is the
-- history the live features were computed from.
--
-- Simple mode skips this file: no lake, no log tables, and the feature jobs read the
-- Kafka topics themselves (see 05_feature_calculations.sql).
--
-- A STATEMENT SET runs the three INSERTs as one Flink job (one slot).
-- ============================================================


-- ── Event log tables (tiered to Iceberg) ─────────────────────────────────────
-- 'table.datalake.enabled' = 'true' opts a table into tiering. The Fluss servers are
-- configured (cloudera-ce-aws, /etc/fluss/*/server.yaml) with
--   datalake.format: iceberg, datalake.iceberg.type: hive,
--   datalake.iceberg.uri: thrift://<fqdn>:9083,
--   datalake.iceberg.warehouse: hdfs://<fqdn>:8020/warehouse/tablespace/external/hive
-- so each table gets an Iceberg twin in the Hive Metastore database `betting`
-- (betting.bets, ...), queryable from Impala and Hue too.
--
-- bucket.key = player_id keeps one player's events in one bucket, in order.

CREATE TABLE IF NOT EXISTS fluss.betting.bets (
  bet_id      STRING,
  player_id   STRING,
  amount      DECIMAL(12,2),
  bet_type    STRING,      -- 'single' | 'accumulator' | 'live'
  sport       STRING,      -- 'football' | 'basketball' | 'tennis' | ...
  odds        DOUBLE,
  event_ts    TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'bucket.num'               = '4',
  'bucket.key'               = 'player_id',
  'table.datalake.enabled'   = 'true',
  'table.datalake.freshness' = '30s'
);

CREATE TABLE IF NOT EXISTS fluss.betting.bet_settlements (
  settlement_id STRING,
  bet_id        STRING,
  player_id     STRING,
  outcome       STRING,        -- 'win' | 'loss' | 'void'
  stake         DECIMAL(12,2),
  payout_amount DECIMAL(12,2),
  event_ts      TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'bucket.num'               = '4',
  'bucket.key'               = 'player_id',
  'table.datalake.enabled'   = 'true',
  'table.datalake.freshness' = '30s'
);

CREATE TABLE IF NOT EXISTS fluss.betting.login_events (
  event_id    STRING,
  player_id   STRING,
  session_id  STRING,
  device_type STRING,
  ip_address  STRING,
  country     STRING,
  event_ts    TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'bucket.num'               = '4',
  'bucket.key'               = 'player_id',
  'table.datalake.enabled'   = 'true',
  'table.datalake.freshness' = '30s'
);


-- ── Ingest: Kafka → Fluss ─────────────────────────────────────────────────────
-- Run this before the feature jobs: they read the Fluss tables from the latest offset,
-- so whatever is ingested before they start is history only (still in Fluss and
-- Iceberg, for queries and for bootstrapping a new feature).

SET 'pipeline.name' = 'ingest-kafka-to-fluss';

-- Resume from the offsets committed on each checkpoint (group feature-lake.features, read
-- only by this job in complete mode), so redeploying the job after a session restart does
-- not copy the topics into the log tables a second time. First run: from the earliest.
EXECUTE STATEMENT SET
BEGIN

INSERT INTO fluss.betting.bets
SELECT bet_id, player_id, amount, bet_type, sport, odds, event_ts
FROM bets_kafka /*+ OPTIONS('scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest') */;

INSERT INTO fluss.betting.bet_settlements
SELECT settlement_id, bet_id, player_id, outcome, stake, payout_amount, event_ts
FROM bet_settlements_kafka /*+ OPTIONS('scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest') */;

INSERT INTO fluss.betting.login_events
SELECT event_id, player_id, session_id, device_type, ip_address, country, event_ts
FROM login_events_kafka /*+ OPTIONS('scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest') */;

END;
