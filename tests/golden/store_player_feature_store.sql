CREATE TABLE IF NOT EXISTS fluss.betting.player_feature_store (
  player_id STRING,
  kyc_tier STRING,
  balance DECIMAL(14,2),
  lifetime_deposits DECIMAL(14,2),
  vip_tier STRING,
  lifecycle_stage STRING,
  self_exclusion_requested BOOLEAN,
  bets_last_10min BIGINT,
  stake_sum_10min DECIMAL(14,2),
  geo_mismatches_15min BIGINT,
  current_loss_streak BIGINT,
  avg_stake_7d DOUBLE,
  last_updated_at TIMESTAMP(3),
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'bucket.num' = '4'
);
