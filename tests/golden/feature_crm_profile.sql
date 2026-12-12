-- Feature crm_profile of fluss.betting.player_feature_store (wizard mode)

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

-- source crm_contacts (http)
CREATE TEMPORARY VIEW crm_contacts_live AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.crm_contacts /*+ OPTIONS('scan.startup.mode' = 'latest') */;

CREATE TEMPORARY VIEW crm_contacts_history AS
SELECT *, PROCTIME() AS proc_time
FROM fluss.betting.crm_contacts;

SET 'pipeline.name' = 'fl-player_feature_store-crm_profile';

INSERT INTO fluss.betting.player_feature_store (player_id, vip_tier, lifecycle_stage, self_exclusion_requested, last_updated_at)
SELECT
  c.player_id                             AS player_id,
  c.vip_tier                              AS vip_tier,
  c.lifecycle_stage                       AS lifecycle_stage,
  c.self_exclusion_requested              AS self_exclusion_requested,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS last_updated_at
FROM fluss.betting.crm_contacts AS c;
