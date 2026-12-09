-- ============================================================
-- Step 1 – Catalogs, CDC sources, Kafka sources & sinks
--
-- Every other file is run with this one as init: the catalogs and the Kafka / CDC
-- tables live only in the SQL Gateway session that creates them
-- (bin/submit_sql.py and the SQL editor both do this).
--
-- ${VAR} placeholders are filled in by bin/render.sh from /opt/feature-lake/feature-lake.env.
--
-- Architecture (Cloudera Base 7.3.2):
--
--   CDP Kafka topics               ingest (03_)        Fluss log tables, tiered ──► Iceberg
--     bets_kafka, ──────────────────────────────►  fluss.betting.bets, ...          (Hive Metastore
--     bet_settlements_kafka,                                │                         + HDFS)
--     login_events_kafka                                    │ feature jobs (05_)
--                                                           ▼
--   PostgreSQL :5433 (players, player_wallets)
--     players_cdc, player_wallets_cdc ── job A (04_) ──► fluss.betting.player_feature_store
--                                                           │
--                                                           │ temporal lookup join (06_)
--                                                           ▼
--                                                      risk_scores (Kafka + PostgreSQL)
-- ============================================================


-- ── Session options ───────────────────────────────────────────────────────────

-- Without this, every event-time window job lags minutes behind wall clock.
--
-- Each Kafka topic has 4 partitions and the generators key every event by player_id, so
-- a player's events stay in one partition (in order) and the players spread over the 4.
-- A Flink Kafka source emits the MINIMUM
-- watermark across the partitions it is assigned, so ONE quiet partition pins the
-- watermark for the whole job. login_events is the worst case (one login every
-- ~10-20 s), so jobD-geo-mismatches would run minutes behind without this.
--
-- MUST be set client-side: table.exec.* options are baked into the compiled plan by
-- whoever submits the job. This file is the init of every submission.
SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';


-- ── Catalogs ──────────────────────────────────────────────────────────────────

-- Fluss catalog: the event log tables and the online feature store (02_).
-- Fluss runs on the cluster node (systemd units fluss-coordinator / fluss-tablet,
-- deployed by cloudera-ce-aws with single_node_enable_fluss_server: true).
CREATE CATALOG fluss WITH (
  'type'              = 'fluss',
  'bootstrap.servers' = '${FLUSS_BOOTSTRAP}'
);

CREATE DATABASE IF NOT EXISTS fluss.betting;

-- The Iceberg catalog (Hive Metastore) is declared in 07_analytics_and_monitoring.sql,
-- next to the queries that use it.

-- NOTE: no JDBC *catalog* here. flink-connector-jdbc 3.4.0 registers two
-- CatalogFactory classes that both claim the 'jdbc' identifier. The jdbc *table*
-- factory is unaffected, so the PostgreSQL sink is declared as risk_score_log below.


-- ── PostgreSQL CDC sources ────────────────────────────────────────────────────
-- The betting database lives in a dedicated PostgreSQL instance on port ${PG_PORT}
-- (bin/postgres.sh) with wal_level=logical. Cloudera Manager's own PostgreSQL is not
-- touched.

CREATE TABLE players_cdc (
  player_id         STRING,
  username          STRING,
  kyc_tier          STRING,
  registration_date DATE,
  country           STRING,
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector'                 = 'postgres-cdc',
  'hostname'                  = '${PG_HOST}',
  'port'                      = '${PG_PORT}',
  'username'                  = 'cdc_user',
  'password'                  = 'admin1',
  'database-name'             = 'betting',
  'schema-name'               = 'public',
  'table-name'                = 'players',
  -- Each postgres-cdc source needs its OWN slot; PostgreSQL allows only one active
  -- connection per replication slot. See postgres/pg_cdc_setup.sql.
  'slot.name'                 = 'flink_cdc_players_slot',
  'decoding.plugin.name'      = 'pgoutput',
  'debezium.publication.name' = 'betting_pub'
);

CREATE TABLE player_wallets_cdc (
  player_id            STRING,
  balance              DECIMAL(14,2),
  lifetime_deposits    DECIMAL(14,2),
  lifetime_withdrawals DECIMAL(14,2),
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector'                 = 'postgres-cdc',
  'hostname'                  = '${PG_HOST}',
  'port'                      = '${PG_PORT}',
  'username'                  = 'cdc_user',
  'password'                  = 'admin1',
  'database-name'             = 'betting',
  'schema-name'               = 'public',
  'table-name'                = 'player_wallets',
  'slot.name'                 = 'flink_cdc_wallets_slot',
  'decoding.plugin.name'      = 'pgoutput',
  'debezium.publication.name' = 'betting_pub'
);


-- ── Kafka sources (CDP Kafka, PLAINTEXT) ──────────────────────────────────────
-- Complete mode: read only by the ingest job (03_ingest_to_fluss.sql), which copies them
-- into the Fluss log tables every feature job reads. earliest-offset, so the Fluss
-- tables (and the Iceberg history behind them) start from the first event of the topic.
-- Simple mode: the feature and scoring jobs read them directly, overriding the startup
-- mode to latest-offset (see 05_feature_calculations.sql).
--
-- On a Kerberized cluster add 'properties.security.protocol' = 'SASL_PLAINTEXT' and
-- 'properties.sasl.kerberos.service.name' = 'kafka' to every Kafka table.

CREATE TABLE bets_kafka (
  bet_id      STRING,
  player_id   STRING,
  amount      DECIMAL(12,2),
  bet_type    STRING,      -- 'single' | 'accumulator' | 'live'
  sport       STRING,      -- 'football' | 'basketball' | 'tennis' | ...
  odds        DOUBLE,
  event_time  STRING,
  event_ts    AS TO_TIMESTAMP(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'connector'                    = 'kafka',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id'          = 'feature-lake.features',
  'scan.startup.mode'            = 'earliest-offset',
  'topic'                        = 'bets'
);

-- Avro: the generators register the schema (datagen/schemas/bet_settlement.avsc) in
-- Cloudera Schema Registry under bet_settlements-value and write the Confluent wire format
-- (schema id + Avro binary), which 'avro-confluent' reads through the registry's
-- Confluent-compatible API. event_ts is an Avro timestamp-millis: no parsing needed.
CREATE TABLE bet_settlements_kafka (
  settlement_id STRING,
  bet_id        STRING,
  player_id     STRING,
  outcome       STRING,        -- 'win' | 'loss' | 'void'
  stake         DECIMAL(12,2),
  payout_amount DECIMAL(12,2),
  event_ts      TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector'                    = 'kafka',
  'format'                       = 'avro-confluent',
  'avro-confluent.url'           = '${SCHEMA_REGISTRY_URL}/api/v1/confluent',
  'avro-confluent.subject'       = 'bet_settlements-value',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id'          = 'feature-lake.features',
  'scan.startup.mode'            = 'earliest-offset',
  'topic'                        = 'bet_settlements'
);

CREATE TABLE login_events_kafka (
  event_id    STRING,
  player_id   STRING,
  session_id  STRING,
  device_type STRING,
  ip_address  STRING,
  country     STRING,
  event_time  STRING,
  event_ts    AS TO_TIMESTAMP(event_time, 'yyyy-MM-dd HH:mm:ss.SSS'),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' SECOND
) WITH (
  'connector'                    = 'kafka',
  'format'                       = 'json',
  'json.ignore-parse-errors'     = 'true',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id'          = 'feature-lake.features',
  'scan.startup.mode'            = 'earliest-offset',
  'topic'                        = 'login_events'
);


-- ── Kafka sink (risk scores output) ──────────────────────────────────────────

CREATE TABLE risk_scores (
  bet_id             STRING,
  player_id          STRING,
  risk_level         STRING,
  risk_reasons       STRING,
  event_ts           TIMESTAMP(3),
  enrichment_lag_ms  BIGINT,
  score_time         TIMESTAMP(3)
) WITH (
  'connector'                    = 'kafka',
  'format'                       = 'json',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'topic'                        = 'risk_scores',
  'properties.group.id'          = 'feature-lake.risk-scores',
  'scan.startup.mode'            = 'earliest-offset'
);


-- ── PostgreSQL sink (risk score audit trail) ─────────────────────────────────
-- Maps to public.risk_score_log (postgres/pg_betting_sink_ddl.sql). Grafana reads it.
-- The PRIMARY KEY makes this an upsert sink, so replays overwrite rather than duplicate.

CREATE TABLE risk_score_log (
  bet_id             STRING,
  player_id          STRING,
  risk_level         STRING,
  risk_reasons       STRING,
  event_ts           TIMESTAMP(3),
  enrichment_lag_ms  BIGINT,
  score_time         TIMESTAMP(3),
  PRIMARY KEY (bet_id) NOT ENFORCED
) WITH (
  'connector'  = 'jdbc',
  'url'        = 'jdbc:postgresql://${PG_HOST}:${PG_PORT}/betting',
  'table-name' = 'public.risk_score_log',
  'username'   = 'root',
  'password'   = 'admin1'
);
