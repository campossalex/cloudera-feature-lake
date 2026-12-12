# Running on Cloudera Base 7.3.2

How the feature store maps onto a cloudera-ce-aws single node, what `install.sh` sets up, and
what to do when something goes wrong. The overview and demo are in the [README](../README.md).

## What the cluster gives us

cloudera-ce-aws deploys an unsecured single node (no Kerberos, TLS or Ranger), RHEL 9, FQDN
`<name_prefix>-node-01.cldr.arpa`. This repo uses these services as they are:

| Service | Endpoint | Used for |
|---|---|---|
| Kafka | `$FQDN:9092` PLAINTEXT | the event topics and `risk_scores` |
| ZooKeeper | `$FQDN:2181` | Fluss coordination (configured by cloudera-ce-aws) |
| HDFS | `hdfs://$FQDN:8020` | Fluss remote storage, Iceberg data, Flink checkpoints |
| Hive Metastore | `thrift://$FQDN:9083` | the Iceberg catalog (Flink writes, Fluss tiering, Impala reads) |
| YARN | RM `:8088` | the Flink session and the Fluss tiering service |
| Flink (CSA 1.20) | `/opt/cloudera/parcels/FLINK/lib/flink` | jobs, SQL Gateway, `yarn-session.sh` |
| Fluss 1.0 server | coordinator `:9123`, tablet `:9124` | systemd units `fluss-coordinator`, `fluss-tablet` |
| Fluss tiering | YARN app `fluss-tiering-service` | copies tiered Fluss tables to Iceberg |
| Impala, Hue | `:21050`, `:8888` | SQL over the Iceberg tier |

cloudera-ce-aws already copies the Kafka, Iceberg, Hive and Fluss connector jars into Flink's
`lib/` (its `flink_libs` tag). `install.sh` adds only what is missing, into
`/opt/feature-lake/flink-lib`, shipped to the session with `yarn-session.sh -t`:

- `flink-sql-connector-postgres-cdc-3.2.1.jar`
- `flink-connector-jdbc-3.4.0-1.20.jar`
- `postgresql-42.7.4.jar`

## What install.sh adds

| Piece | Where | Notes |
|---|---|---|
| `feature-lake.env` | `/opt/feature-lake` | endpoints and ports, detected once. Delete it to detect again. |
| Kafka topics | `bets`, `bet_settlements`, `login_events`, `risk_scores`, `risk_scores_flask` | 4 partitions, replication 1 |
| HDFS | `/feature-lake/{checkpoints,savepoints}`, `/user/ec2-user` | |
| PostgreSQL | `:5433`, data in `/var/lib/pgsql/feature-lake`, unit `feature-lake-postgres` | `wal_level=logical` for CDC; databases `betting` (the demo) and `featurelake` (the app's registry); Cloudera Manager's PostgreSQL is not touched |
| Flink session | YARN app `feature-lake-session`, REST/UI pinned to `:18081` | JM 2 GB, TM 8 GB, 16 slots, checkpoints every 60 s to HDFS, retained on cancel (the app redeploys from them) |
| Flink jars | `/opt/feature-lake/flink-lib`, shipped to the session | postgres-cdc, mysql-cdc + MySQL driver, JDBC + PostgreSQL driver, avro-confluent-registry |
| SQL Gateway | `:8083`, a local Java process bound to the session | own config without a checkpoint interval (see below) |
| Python venv | `/opt/feature-lake/venv` (python3.11) | flask, kafka-python, pyfluss 1.0, pyiceberg, onnxruntime, scikit-learn |
| Grafana OSS 11.3 | `/opt/feature-lake/grafana`, `:3000` | anonymous Admin, provisioned dashboard and datasource |
| Apps | `/opt/feature-lake/app` | feature store app + SQL editor `:8094`, lookup API `:9052`, outliers `:9050`, inference `:9051`, homepage `:8000`, baseline generator |
| Iceberg database | Hive database `betting` | created by Fluss tiering on the first commit |

The SQL in `flink_sql/` holds `${VAR}` placeholders; `bin/render.sh` fills them from
`feature-lake.env` into `/opt/feature-lake/sql`. Only a fixed list of variables is substituted,
so Fluss's `bets$lake` survives.

### The jobs

The feature jobs belong to the app (`sql-editor/featurelake/`). `install.sh` imports
`seed/betting.json` through it (`bin/fl.py import`, with `--simple` in simple mode, which drops
the materialization and `avg_stake_7d`) and calls `bin/fl.py deploy-all --all`. The app then:

1. creates each store's Fluss table and adds any column it lacks (`ALTER TABLE … ADD`);
2. creates each materialized source's Fluss table, sets the HDFS ACLs its Iceberg twin needs,
   and deploys its ingest job `fl-ingest-<source>`;
3. deploys one job per feature, `fl-<store>-<feature>`, each in its own gateway session with
   the generated source DDL, then records the deployment in the registry. Window features
   that name the same **job group** (`spec.job_group`) run as one job instead,
   `fl-<store>-g-<group>`: one read of the source, one OVER window computing every member's
   aggregate, one INSERT writing all their columns, one slot. Members must share the source,
   window, time, filter, reset and runtime settings (checked on save); each keeps its own
   aggregate, column, checks, default and versions. Deploying or stopping a member redeploys
   the group's job with the members that should run (stopped with the last one); a changed
   member list is a new query, so the job starts without window state and refills within one
   window. In the seed, `bets_last_10min` and `stake_sum_10min` share `bets_10min`.

A job that already runs is left alone. Stopping a feature from the app takes a savepoint;
redeploying resumes from it, or from the last retained checkpoint, when the generated SQL has
not changed (otherwise it starts fresh). A reconciler thread checks Flink every 10 s and
records each job's state, latest checkpoint and error.

The two scoring jobs are not features. They still come from the SQL files, through
`bin/submit_sql.py run --only <pipeline.name> <file>` (the file's DDL runs, only the named job
is submitted): `risk-score-log-postgres` from `06`, and `risk-scoring-kafka-v2` from `08`
(complete mode) or `risk-scoring-kafka` from `06` (simple mode).

| Mode | Jobs |
|---|---|
| complete | `fl-ingest-{bets,bet_settlements,login_events}`, five `fl-player_feature_store-*` (six features, two in one job group), two scoring jobs: 10 |
| simple | four `fl-player_feature_store-*` (five features, no `avg_stake_7d`), two scoring jobs: 6 |

The tiering service is its own YARN application, not a job in the session.

### The app's notes

- **No authentication.** Anyone who reaches `:8094` can define, deploy and stop jobs, and
  anyone who reaches `:9052` can read every store. Restrict both with the EC2 security group.
- **Credentials in plain text.** A CDC source's database password is stored in the registry
  as is (masked in every API response and page, and in the generated DDL the pages show; the
  deployed job gets the real one).
- **CDC slots.** Each job that reads a PostgreSQL CDC source creates its own replication slot,
  `fl_<source>_<consumer>_<hash>`. Deleting a feature does not drop its slot, and an unused slot keeps
  WAL forever: drop it with
  `SELECT pg_drop_replication_slot('<slot>')` (list them in `pg_replication_slots`).
  MySQL CDC jobs use a server id derived from the job name.
- **Avro and Schema Registry.**
  - Kafka Avro sources use the cluster's Cloudera Schema Registry service, through its Confluent-compatible API (`$SCHEMA_REGISTRY_URL/api/v1/confluent`, default `http://<fqdn>:7788`). Flink reads them with its `avro-confluent` format.
  - Producers must write the Confluent wire format: a 0 byte, the 4-byte schema id, then the Avro binary. Flink SQL can't read Cloudera's own serializer framing.
  - In the demo, `bet_settlements` is Avro:
    - `datagen/avro_kafka.py` registers `datagen/schemas/bet_settlement.avsc` under `bet_settlements-value` and writes that framing. The schema has a real `event_ts` timestamp-millis, so no string parsing.
    - `install.sh` checks that the registry answers.
    - Schema Registry has a link in the app's sidebar.
  - To add another Avro topic: register its schema in Schema Registry, then add a Kafka source with format "Avro (Schema Registry)" and its subject. The columns are discovered from the schema.
- **Registry backups.** `curl :8094/api/fl/export > defs.json` saves every definition;
  `bin/fl.py import defs.json` restores it.

## Gotchas

- **Fluss can't change a lake table's schema out of the box.** The parcel's Iceberg plugin
  (`lib/fluss/plugins/iceberg`) pairs `fluss-lake-iceberg-1.0.0.jar`, whose Iceberg 1.10.1 has
  Jackson relocated to `org.apache.iceberg.shaded.com.fasterxml`, with a plain
  `iceberg-hive-metastore-1.10.1.jar`. Creating a lake table works, but an `ALTER TABLE … ADD`
  on one (a new feature column reaching a store's history table) fails in the coordinator with
  `NoSuchMethodError … JsonUtil.mapper()`. `install.sh` runs `bin/patch_fluss_iceberg.sh`,
  which rewrites that jar's Jackson references to the relocated package (one class,
  `HMSTablePropertyHelper`; the original is kept in `/opt/feature-lake/backup`), then the Fluss
  service needs one restart in Cloudera Manager. A parcel redeploy undoes the patch: rerun the
  script. Until then the app keeps the history without the new column and says so.
- **The Fluss coordinator reads Iceberg metadata the tiering service wrote.** Tiering runs as
  `flink`, so the app's HDFS ACL on `<db>.db` (current and default) grants `fluss` as well as
  `flink` and the app's user; without it the same `ALTER TABLE` fails with
  `Permission denied: user=fluss`.

- **Fluss server off by default.** `single_node_enable_fluss_server` is `false` in
  cloudera-ce-aws. Preflight fails on `:9123` with the fix: set it to `true` and run
  `./start.sh cluster --tags fluss` from the cloudera-ce-aws checkout.
- **Stable Flink URL.** A YARN session's JobManager normally gets a random REST port, which
  goes stale after a restart. The session pins `rest.bind-port: 18081`;
  `/opt/feature-lake/run/flink_url` holds the URL in use (the YARN proxy URL if the port was
  taken).
- **Checkpoints and interactive queries.** The session checkpoints every 60 s, but the SQL
  Gateway uses its own config without a checkpoint interval, so a `SELECT` in the editor
  returns rows at once instead of waiting for a checkpoint. The jobs that need checkpoints
  (Fluss and JDBC sinks commit on them) set the interval themselves.
- **Tiering runs as `flink`.** cloudera-ce-aws starts the tiering service as the `flink`
  user; `install.sh` resubmits it if it is missing or broken (below). The SQL editor shows
  its state from the ResourceManager REST API and cannot start it.
- **CSA ignores `-D` on `flink run -t yarn-per-job`.** Neither `yarn.application.name` nor
  `yarn.ship-files` applies, so cloudera-ce-aws's tiering app shows up as "Flink per-job
  cluster". `bin/tiering_app.py` finds it by the job it runs ("Fluss Lake Tiering Service"),
  and `install.sh` submits with the YARN CLI flags instead (`-m yarn-cluster -ynm -yt`).
- **Avro 1.11 vs 1.12.** Fluss 1.0's Iceberg writer calls `LogicalTypes.timestampNanos()`
  (Avro 1.12), but the Flink parcel's `lib/avro-1.11.5.jar` comes first: tiering fails every
  round and nothing reaches Iceberg. Shipped jars sort ahead of `lib/`, so the tiering
  service ships `/opt/feature-lake/avro-lib/avro-1.12.0.jar` (`-yt`) and the session ships it
  in `flink-lib/`. `install.sh` replaces a tiering app that shows this error.
- **The Iceberg files belong to `fluss:hive`, mode 660/770.** The Fluss servers create the
  tables, the tiering service (`flink`) and the session (`ec2-user`) must read them.
  `install.sh` adds HDFS ACLs (with defaults, so new files inherit) on
  `/warehouse/tablespace/external/hive/betting.db` right after 03 creates the tables.
- **HttpClient missing from Fluss's Iceberg plugin.** The CDH Hive Metastore client needs
  Apache HttpClient: without it, creating a tiered table fails with "Failed to connect to
  Hive Metastore" (`NoClassDefFoundError: org/apache/http/HttpRequestInterceptor`, only
  visible when the plugin is loaded by hand). `install.sh` links CDH's httpclient and
  httpcore into `/opt/fluss/plugins/iceberg` and restarts the Fluss servers once.
- **Fluss coordinator stuck as standby.** When the coordinator's ZooKeeper session
  expires (a 30 s stall was enough), Fluss 1.0 drops leadership and never runs for
  election again. Port 9123 stays open, but every client fails with
  `NotCoordinatorLeaderException: This coordinator server is not the current leader`.
  `install.sh` and `uninstall.sh` check for `/fluss/coordinators/active` in ZooKeeper
  and restart `fluss-coordinator` if it is missing. By hand:
  `sudo systemctl restart fluss-coordinator`.
- **Two Iceberg builds in Flink `lib/`.** `fluss-lake-iceberg` bundles Iceberg, next to
  Cloudera's `iceberg-flink-runtime`. The SQL Gateway therefore gets the containers' exact
  classpath order (shipped `flink-lib/`, then `lib/`, sorted); a `lib/*` wildcard made lake
  reads fail with `InvalidClassException: org.apache.iceberg.BaseFile`.
- **Batch queries need framework off-heap memory.** The batch-shuffle pool (64 MB) comes
  from framework off-heap memory, which the streaming jobs already fill at the 128 MB
  default. The session sets `taskmanager.memory.framework.off-heap.size: 384m`.
- **SQL Gateway port.** The gateway falls back to `rest.bind-port` for its own endpoint, so
  its config drops the session's `rest.bind-port: 18081` and sets
  `sql-gateway.endpoint.rest.bind-port`.
- **Timezones.** Everything runs in UTC (`table.local-time-zone`, the generators get `TZ=UTC`):
  the generators write naive timestamps that the jobs read as UTC.
- **Impala sees new data late.** The tiered tables are written by Fluss through the Hive
  Metastore, not by Impala: run `INVALIDATE METADATA betting.<table>` (or `REFRESH`) before
  querying.
- **Logical replication slots.** Job A holds `flink_cdc_players_slot` and
  `flink_cdc_wallets_slot`. An ad hoc CDC query needs its own `slot.name`, or it fights job A
  for the slot. `uninstall.sh --data` drops the instance and the slots with it.
- **Port 8084 is Cloudera Manager's.** The Event Server of the Cloudera Management Service
  listens on 8084, so the SQL editor uses 8094.
- **YARN memory.** The session needs an 8 GB container (TaskManager) and 10 GB in all, plus
  ~3 GB per tiering service; Cloudera Manager's defaults are smaller. Preflight runs
  `bin/yarn_memory.py`, which reads NodeManager *Container Memory* and ResourceManager
  *Container Memory Maximum* through the Cloudera Manager API and, below 16 GB / 8 GB, raises
  them and restarts YARN (`CM_PASSWORD`, `YARN_NM_MEMORY_MB`, `YARN_MAX_ALLOCATION_MB`,
  `YARN_AUTOCONFIG=0` to only check: see the README). It refuses when 16 GB is more than half
  the host's RAM. If the free memory is still short, stop other YARN apps or reduce
  `taskmanager.memory.process.size` in `bin/flink-session.sh`.

## Iceberg REST Catalog (optional)

Cloudera 7.3.2 serves an Iceberg REST Catalog from the Hive Metastore (Cloudera Manager: Hive
Metastore > Configuration > Enable REST Catalog Service). cloudera-ce-aws does not enable it.
Writes never use it; it is a read path for external engines.

On the first run `install.sh` probes `http://$FQDN:8090` (and the `/icecli`, `/iceberg`, `/hms`
prefixes) for `/v1/config`, and stores the first that answers as `ICEBERG_REST_URI`. With it:

- `07_analytics_and_monitoring.sql` has an `iceberg_rest` catalog for Flink reads.
- `bin/training_set.py` reads `betting.bets` and `betting.bet_settlements` with pyiceberg.
  Without it, the script prints the equivalent Flink batch query instead.

If you enable the REST Catalog after installing, set `ICEBERG_REST_URI` in
`/opt/feature-lake/feature-lake.env` (plus `ICEBERG_REST_WAREHOUSE` or `ICEBERG_REST_TOKEN` if
your endpoint needs them) and rerun `./install.sh`.

## Throughput tuning

**Partitions, buckets and parallelism:**
- Every topic has 4 partitions, and every Fluss table has 4 buckets (`buckets` of the source or store).
- A Flink source splits them across its subtasks, so a job reads them in parallel only when its parallelism is above 1. By default every job runs at parallelism 1 and a single subtask reads all 4.
- The generators key every event by `player_id`, so one player's events stay in one partition, in order. Event time and MATCH_RECOGNIZE rely on that once there are several subtasks.

**Settings for one job** (a feature's **Runtime** section; a source's materialize box for its ingest job):

| Setting | What it changes | When |
|---|---|---|
| Parallelism | `parallelism.default` of that job; each subtask takes a task slot | The source can use up to its partitions/buckets; above that, only the operators after the source (aggregation, sink) spread further |
| State: RocksDB | `state.backend.type = rocksdb`, incremental checkpoints | Large state (long windows × many keys, e.g. `avg_stake_7d` over 3M players): it's off the JVM heap, so no GC stalls |
| Checkpoint every | `execution.checkpointing.interval` (default 60 s) | Longer: less overhead, more to replay after a failure |
| State TTL | `table.exec.state.ttl` | Joins and GROUP BY that would otherwise keep every key forever |

**How deploys handle these settings:**
- A deploy that needs more slots than the session has free is refused with the numbers.
- Changing only these settings keeps the job's state: the redeploy restores from the savepoint, and Flink rescales keyed state.

**Session-wide settings** (`bin/flink-session.sh`, for an admin):
- `taskmanager.numberOfTaskSlots` (16): the total parallelism all jobs can use.
- `taskmanager.memory.process.size` (8 g, one TaskManager).
- `yarn.containers.vcores`.
- `heartbeat.timeout` (50 s): a TaskManager that stalls longer is declared lost, and every job on it restarts.

**Load tests** (the Load generator UI on `:9054`, linked from the app's Components list and the homepage):
- It lists the Kafka topics the baseline generator produces (`bets`, `bet_settlements`, `login_events`), with the FeatureLake features each one feeds, and sets each topic's events per second. The generator serves the UI and applies a change within a second: `GET`/`PUT /rates` on `LOADGEN_PORT`. Like the outlier generator's UI, it has no login: keep the port to trusted addresses in the security group.
- An empty rate or 0 is the demo pace. Settlements settle real bets 30–120 s after placement, so their rate can't exceed the bets' and follows it with that delay.
- Limits: `LOADGEN_MAX_PER_SECOND` per topic (10,000) and `LOADGEN_MAX_TOTAL` (20,000), in `feature-lake.env`. Rates go back to the demo pace after the time chosen on the page (10 min by default), on *Reset*, or when the generator restarts.
- `LOADGEN_WORKERS` producer processes (default: up to 4) split every raised rate; each tops out near 3,000 events/s. At the demo pace only one sends. The page shows the rate actually sent next to the target.
- Starting rates can still be set in `[GENERATOR]` (`bets_per_second`, ...) or as environment variables.

**What the stress test showed** (2500 bets/s, 1600 settlements/s, 3M players, one 16-core node):
- The node ran out of CPU. The single TaskManager stalled for about 90 s, so all jobs restarted twice.
- Scale with parallelism and RocksDB only where there's CPU to spare. Otherwise, add nodes or move the generators off the node.

## Operating it

```bash
bin/services.sh status                 # the apps
bin/services.sh restart inference      # one app
bin/flink-session.sh status            # YARN session and SQL Gateway
tail -f /opt/feature-lake/logs/*.log
sudo systemctl status feature-lake-postgres fluss-coordinator fluss-tablet
yarn application -list
```

### Alerts, health and the lookup API's serving rules

Two optional settings in `/opt/feature-lake/feature-lake.env` (restart the apps after a change:
`bin/services.sh restart editor featureapi`):

| Variable | Effect |
|---|---|
| `ALERT_WEBHOOK_URL` | Every job alert (failed, lost, restarted, running again) is POSTed here as `{"text": ...}`: a Slack incoming webhook works as is. Alerts are listed on `/alerts` and by `bin/fl.py alerts` either way. |
| `FEATURE_API_KEY` | The lookup API on `:9052` requires `X-API-Key: <key>` (except `/health`). The app's lookup tester and the Health strip send it for you. |
| `SERVED_LOG_TOPIC` | The lookup API sends every answer (store or set, key, values, defaults, stale, request parameters) to this Kafka topic, fire and forget. `bin/fl.py import seed/served_log.json` then `deploy-all` lands it in Fluss and Iceberg (one more ingest job). |

The reconciler checks the jobs every 10 s and raises one alert per change of state; a restart
is seen from Flink's `numRestarts`. The Health strip on a store page comes from the lookup
API's own lookups over the last 5 minutes (`GET /v1/stores/<store>/stats`): nothing extra is
read from Fluss. A row's age is its `last_updated_at`, which every feature of the store writes,
so "stale" means no feature has written that key for longer than the store's max staleness.
Defaults and checks are serving rules: changing them does not make a new job version or need a
redeploy (the lookup API reloads them within 15 s).

### The offline store: history and trends

With history on (the store's Settings), the app deploys `fl-history-<store>`: an `INSERT` from
the Fluss virtual table `<store>$changelog` (every insert, update and delete, the full row after
the partial updates merged) into `<store>__history`, a Fluss **log** table tiered to Iceberg
whenever the cluster has the lake (`MODE=complete`), whether or not the store's own table is.
Columns: the key, every store column, `last_updated_at`, and `change_type`, `log_offset`,
`logged_at` (Fluss reserves `_change_type` and `_log_offset`, hence the names). `logged_at` is
the Fluss commit time: when the lookup API could first serve the change, which is what a
point-in-time read must use. Fluss keeps the log's tail (`table.log.ttl`, 7 days by default);
Iceberg keeps everything, as `<db>.<store>__history` in Hue/Impala.

A feature that adds a column redeploys the history job (a new query: it starts from just before
the old one stopped; the overlap is dropped by `(key, log_offset)`, unique per change).

The Trend tab and the editor's lake queries are **Flink batch jobs**: each needs a
free task slot of the session. The session has 20 (`taskmanager.numberOfTaskSlots` in
`bin/flink-session.sh`; YARN has no room for a second 8 GB TaskManager on a 16 GB node), and a
batch request is refused with a clear message when none is free. Raised parallelisms take slots
too: the Flink UI's overview shows what is free.

| Call | What |
|---|---|
| `GET /api/fl/stores/<s>/features/<f>/profile?days=N` | per day: row versions, nulls, min, mean, max (N from 1 to 365; default the store's `profile_days`); cached an hour, `&refresh=1` |
| `GET /v1/sets/<set>/<key>`, `POST /v1/sets/<set>/lookup` | a feature set from the lookup API |

`bin/fl.py profile <store> <feature> --days N`, `sets` and `set-lookup` do the same from a
shell.

### HTTP API sources

An HTTP source's ingest job, `fl-ingest-<source>`, runs the `http-scan` connector from
`/opt/feature-lake/connectors/flink-http-scan.jar`. The job script loads it with `ADD JAR`,
so it is not in `flink-lib` and adding or upgrading it needs no session restart: rebuild with
`connectors/flink-http-scan/build.sh`, rerun `bin/render.sh`, redeploy the source.

- **Secrets:** a source stores `${NAME}` references; the app fills them from
  `feature-lake.env` (exported to the app by `bin/services.sh`) only when it submits the job.
  After adding or changing a secret: `bin/services.sh restart editor`, then redeploy the
  source. A missing variable fails the deploy with its name; the shown SQL keeps the
  reference.
- **Where it is:** the job's checkpoints hold the cursor and the page. `flink list` / the
  Flink UI show it like any ingest job; its log names each sync (`pages`, `records`,
  `requests`, the new cursor).
- **The demo's mock CRM:** `POST http://<node>:9050/crm/v3/objects/contacts/search`
  (HubSpot's search shape, 100 per page), one contact per player, a few changing each minute.
  `GET /crm/v3/objects/contacts/_stats` counts them.
- **A real CRM:** set the token in `feature-lake.env`, then on the source page pick the
  HubSpot or Salesforce preset (or change `crm_contacts`' URL and auth) and redeploy.

### The MCP server (agents)

`bin/services.sh` runs `mcp_server/server.py` on `:9053` (path `/mcp`, streamable HTTP;
`/health` without auth). It calls the lookup API and the app's API, so it serves exactly what
models are served, and it holds no state. Settings in `/opt/feature-lake/feature-lake.env`
(then `bin/services.sh restart mcp`):

| Variable | Effect |
|---|---|
| `MCP_TOKEN` | Clients must send `Authorization: Bearer <token>`. Unset: anyone who reaches the port can call the tools (the server logs a warning). |
| `MCP_ALLOW_WRITE=1` | Also registers the authoring tools (draft, validate, preview, save, deploy and stop features, save feature sets, serving rules). Off: they are not even listed. Nothing deletes, imports or runs arbitrary SQL. |

Tools, all read-only unless noted:

| Group | Tools |
|---|---|
| Serving | `get_features`, `get_features_batch` (≤ 100 keys), `get_feature_set`, `explain_value` (value, default?, stale?, age, the feature and job that write it, its checks) |
| Catalog | `list_stores`, `describe_store`, `search_features` (words or `#tag`), `describe_feature` (definition and SQL), `list_feature_sets`, `describe_feature_set`, `list_sources`, `lineage` (source, store or feature) |
| Health | `store_health`, `job_status`, `recent_alerts`, `feature_trend` (from the Iceberg history: a batch job) |
| Authoring (write) | `draft_feature`, `validate_feature`, `preview_feature`, `save_feature`, `deploy_feature`, `stop_feature`, `save_feature_set`, `set_serving_rules` |

Resources `featurelake://stores/{store}`, `featurelake://sets/{name}`,
`featurelake://features/{store}/{feature}`; prompts `investigate_stale_feature` and
`explain_entity`. Lookups through it carry `client=mcp` as a request parameter, so with
`SERVED_LOG_TOPIC` set, what an agent was served is kept like any model's.

Connect Claude Code (the port must be open to you in the security group):

```bash
claude mcp add --transport http featurelake http://<node>:9053/mcp --header "Authorization: Bearer <MCP_TOKEN>"
```

or run it locally over stdio against the node's two APIs:

```bash
claude mcp add featurelake -e FEATURELAKE_URL=http://<node>:9052 -e FEATURELAKE_APP_URL=http://<node>:8094 -- python mcp_server/server.py --stdio
```

### A job failed

The Flink UI on `:18081` shows the exception. Jobs restart with exponential backoff (10 s to
2 min). If one stays failed, cancel it in the UI and rerun `./install.sh`: it redeploys the
missing job only.

### The session is gone (YARN or node restart)

```bash
./install.sh
```

It starts a new session and a new gateway, then redeploys every job (the app restores each
feature from its last retained checkpoint when its SQL is unchanged). The stores page's
*Redeploy all* does the same for the features alone. Fluss tables and the
Iceberg tier are kept. The ingest job resumes from the Kafka offsets it committed at its
last checkpoint, so at most a minute of events lands in the log tables twice; the other
jobs read Fluss from the latest offset.

### Reset from scratch

```bash
./uninstall.sh --data -y
./install.sh
```

`--data` drops, in order: every Fluss database the app's registry lists (`fluss.betting` for
the demo; through the gateway, before the session stops),
the session and gateway, the Kafka topics and consumer groups, the Hive databases of the same
names (through Impala), `/feature-lake` on HDFS, and the PostgreSQL instance with the registry. The Fluss servers and
the tiering service stay; they belong to cloudera-ce-aws.

To switch between complete and simple mode, reset: `./install.sh --reset` or
`./install.sh --reset --simple`.

## Deployed on onenode-node-01 (2026-12-05)

CDP 7.3.2 SP2 single node from cloudera-ce-aws (Flink 1.20.5-csa1.18.2, Fluss 1.0.0 server
added with `--tags fluss`, YARN container memory raised to 24 GB). Verified:

- All 8 jobs RUNNING with checkpoints every 60 s and no restarts; the session takes 8 GB of
  YARN, the tiering service 3 GB.
- Every bet scored about 0.5 s after its event time; the inference API reads the same rows
  through pyfluss in about 100 ms, with the ONNX model loaded.
- The outlier generator: `BOT_001` and `GEO_001` → FRAUD_HIGH, `STREAK_001` → RG_ALERT,
  `SPIKE_001` → STAKE_SPIKE, in PostgreSQL and in Grafana.
- Tiering: `betting.bets`, `bet_settlements`, `login_events` in Iceberg, queried from Impala;
  the union read (`fluss.betting.bets` vs `bets$lake`) and the point-in-time training set
  from 07 in the SQL Gateway.

Found and fixed on the way (all now in the scripts): port 8084 taken by Cloudera Manager,
the gateway/JobManager port clash, HttpClient in the Fluss Iceberg plugin, the HDFS ACLs,
the Avro clash, the ignored `-D` options, the gateway classpath order, batch off-heap
memory, the ingest replay on restart, and two outlier generator timing bugs (GEO's bet
was scored before its second login counted; STREAK emitted the streak with no bet after
it, and with 9 bets tripped BOT_VELOCITY first).

Still open: the Iceberg REST Catalog path (`bin/training_set.py` against it) was not tested,
since cloudera-ce-aws does not enable it. The HttpClient, Avro and ACL fixes belong in
cloudera-ce-aws's Fluss play too.
