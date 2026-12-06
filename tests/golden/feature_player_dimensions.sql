-- Feature player_dimensions of fluss.betting.player_feature_store (wizard mode)

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

-- source players (cdc_postgres)
CREATE TEMPORARY TABLE src_players (
  player_id STRING,
  username STRING,
  kyc_tier STRING,
  registration_date DATE,
  country STRING,
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector'                 = 'postgres-cdc',
  'hostname'                  = 'pg.example',
  'port'                      = '5433',
  'username'                  = 'cdc_user',
  'password'                  = 'admin1',
  'database-name'             = 'betting',
  'schema-name'               = 'public',
  'table-name'                = 'players',
  'slot.name'                 = 'fl_players_fl_player_feature_store_player_dimensio_0aefe0',
  'decoding.plugin.name'      = 'pgoutput',
  'debezium.publication.name' = 'betting_pub'
);

CREATE TEMPORARY VIEW players_live AS
SELECT *, PROCTIME() AS proc_time
FROM src_players;

-- source player_wallets (cdc_postgres)
CREATE TEMPORARY TABLE src_player_wallets (
  player_id STRING,
  balance DECIMAL(14,2),
  lifetime_deposits DECIMAL(14,2),
  lifetime_withdrawals DECIMAL(14,2),
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector'                 = 'postgres-cdc',
  'hostname'                  = 'pg.example',
  'port'                      = '5433',
  'username'                  = 'cdc_user',
  'password'                  = 'admin1',
  'database-name'             = 'betting',
  'schema-name'               = 'public',
  'table-name'                = 'player_wallets',
  'slot.name'                 = 'fl_player_wallets_fl_player_feature_store_player_d_56393f',
  'decoding.plugin.name'      = 'pgoutput',
  'debezium.publication.name' = 'betting_pub'
);

CREATE TEMPORARY VIEW player_wallets_live AS
SELECT *, PROCTIME() AS proc_time
FROM src_player_wallets;

SET 'pipeline.name' = 'fl-player_feature_store-player_dimensions';

INSERT INTO fluss.betting.player_feature_store (player_id, kyc_tier, balance, lifetime_deposits, last_updated_at)
SELECT
  p.player_id                             AS player_id,
  p.kyc_tier                              AS kyc_tier,
  w.balance                               AS balance,
  w.lifetime_deposits                     AS lifetime_deposits,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS last_updated_at
FROM src_players AS p
JOIN src_player_wallets AS w ON p.player_id = w.player_id;
