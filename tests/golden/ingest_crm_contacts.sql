-- Materialize source crm_contacts into fluss.betting.crm_contacts

ADD JAR '/opt/feature-lake/connectors/flink-http-scan.jar';

SET 'table.exec.source.idle-timeout' = '5 s';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss WITH (
  'type' = 'fluss',
  'bootstrap.servers' = 'fluss.example:9123'
);

CREATE TEMPORARY TABLE src_crm_contacts (
  player_id STRING,
  vip_tier STRING,
  lifecycle_stage STRING,
  self_exclusion_requested BOOLEAN,
  updated_at TIMESTAMP(3),
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector'                          = 'http-scan',
  'url'                                = 'http://${FQDN}:${OUTLIERS_PORT}/crm/v3/objects/contacts/search',
  'method'                             = 'POST',
  'body'                               = '{"filterGroups":[{"filters":[{"propertyName":"lastmodifieddate","operator":"GT","value":"{since_ms}"}]}],"sorts":[{"propertyName":"lastmodifieddate","direction":"ASCENDING"}],"properties":["player_id","vip_tier","lifecyclestage","self_exclusion_requested"],"limit":100}',
  'records.path'                       = 'results',
  'pagination.type'                    = 'cursor',
  'pagination.cursor.path'             = 'paging.next.after',
  'pagination.cursor.param'            = 'body:after',
  'incremental.field'                  = 'updatedAt',
  'incremental.type'                   = 'timestamp',
  'incremental.initial'                = '2020-01-01T00:00:00Z',
  'incremental.overlap'                = '60 s',
  'incremental.restart-after-records'  = '10000',
  'interval'                           = '60 s',
  'max-rps'                            = '10',
  'auth.type'                          = 'none',
  'json.path.player_id'                = 'properties.player_id',
  'json.path.vip_tier'                 = 'properties.vip_tier',
  'json.path.lifecycle_stage'          = 'properties.lifecyclestage',
  'json.path.self_exclusion_requested' = 'properties.self_exclusion_requested',
  'json.path.updated_at'               = 'updatedAt'
);

SET 'pipeline.name' = 'fl-ingest-crm_contacts';

INSERT INTO fluss.betting.crm_contacts
SELECT player_id, vip_tier, lifecycle_stage, self_exclusion_requested, updated_at
FROM src_crm_contacts;

CREATE TABLE IF NOT EXISTS fluss.betting.crm_contacts (
  player_id STRING,
  vip_tier STRING,
  lifecycle_stage STRING,
  self_exclusion_requested BOOLEAN,
  updated_at TIMESTAMP(3),
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'bucket.num' = '4'
);
