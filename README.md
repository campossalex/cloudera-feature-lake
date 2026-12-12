# cloudera-feature-lake

A real-time feature store for a sports-betting platform, deployed on a **Cloudera Base 7.3.2**
single node. It is the use case from
[realtime-feature-store](https://github.com/campossalex/realtime-feature-store), moved off
docker-compose onto the cluster's own services:

| Piece | Here |
|---|---|
| Event bus | the cluster's **Kafka** (PLAINTEXT, `:9092`) |
| Stream processing | **Flink 1.20 (CSA) on YARN**: one session `feature-lake-session`, Flink SQL through the SQL Gateway |
| Online feature store | **Apache Fluss 1.0** primary-key table `fluss.betting.player_feature_store` |
| Event history | Fluss log tables tiered to **Iceberg** tables in the **Hive Metastore** on **HDFS**, readable from Flink, Impala and Hue |
| Iceberg REST Catalog | optional read path (training sets) when it is enabled in the Hive Metastore |
| Dimensions | a feature-store **PostgreSQL** on `:5433`, streamed with postgres-cdc (Cloudera Manager's PostgreSQL is not touched) |
| API data | any JSON **HTTP API** (CRM, payments, ticketing, internal REST or GraphQL) synced into Fluss by a Flink job (`connectors/flink-http-scan`) |
| Feature store app | sources inventory, feature stores, a feature wizard and SQL mode, one Flink job per feature, live diagrams; registry in PostgreSQL |
| Lookup API | every feature store served by its key from Fluss (pyfluss), `:9052` |
| Apps | SQL editor, data generators, inference API (pyfluss + ONNX), Grafana, homepage: plain processes on the node |

The cluster is built by [cloudera-ce-aws](https://github.com/campossalex/cloudera-ce-aws).
This repo runs separately: once the cluster is up, ssh to the node, clone this repo and run
`./install.sh`.

## The application

The SQL editor on `:8094` has grown into a feature-store application. An admin:

- **registers sources** (`/sources`): Kafka topics in JSON (schema inferred from a sample) or
  Avro (schema from the cluster's Cloudera Schema Registry; the demo's `bet_settlements` is
  Avro), Fluss tables, PostgreSQL / MySQL tables through Flink
  CDC, and **HTTP APIs** (see below). A Kafka or CDC source can be **materialized** into a Fluss table by one ingest job,
  optionally **tiered** to Iceberg, so features can replay its history; an HTTP API source
  always is;
- **defines feature stores** (`/stores`): one Fluss primary-key table each, with a mandatory
  unique key, optional dimensions, any number of features, and `last_updated_at`, written with
  every update. Tiering to Iceberg is optional;
- **builds features** (`/stores/<store>/features/new`), each one Flink job that writes only its
  own columns (Fluss partial updates), so many jobs feed one store. The **wizard** has two
  templates, *latest value / dimension* (with joins) and *windowed aggregate* (COUNT, SUM, AVG,
  MIN, MAX, COUNT DISTINCT, with an optional reset when a key goes quiet and an optional
  bootstrap from the lake history). **Expert mode** is plain SQL: a `SELECT` the app wraps, or a
  full script. Every feature has live generated SQL, *Validate* (`EXPLAIN`), *Preview rows*,
  *Deploy*, *Stop* (with a savepoint) and *Redeploy* (from the savepoint or the last retained
  checkpoint);
- **watches it run**: every feature and store page opens on an interactive data-flow diagram
  (source → ingest → Fluss → Iceberg → job → store → lookup API), coloured by the Flink job
  state, with records/s, moving edges while data flows, hover to trace a path, and a side panel
  per node (schema and live sample, job SQL and deployments, store columns, a lookup tester,
  Iceberg snapshots). `/pipeline` shows every store at once;
- **serves the features**: the lookup API on `:9052`
  (`GET /v1/stores/<store>/<key>`, `POST /v1/stores/<store>/lookup`) reads any store by its key.
  Per column, a **default** is served when the value is null or the key has no row; a store's
  **max staleness** marks older rows `"stale": true`, overridable per request
  (`?max_staleness=30s`, and `?strict=1` to serve defaults instead of stale values). The client
  in `clients/python` (`pip install clients/python`) wraps it:
  `Client(url).get(store, key)`, `.lookup(store, keys)`, `.lookup_df(...)`;
- **catalogs and checks them**: features and sources carry **tags** and an **owner**
  (searchable with ⌘K, `#fraud` lists everything tagged fraud), output columns can carry
  **checks** (not null, min, max, allowed values) that *Preview rows* profiles and the lookup API
  counts live, and each feature keeps its **history** (every version, a diff of any two, restore);
- **is told when something breaks**: the store page's **Health** strip (lookups/s, found %,
  freshness, stale %, broken checks) and the **Alerts** page (a job failed, was lost, restarted,
  or recovered), also POSTed to `ALERT_WEBHOOK_URL` (Slack-style JSON) when it is set;
- **keeps an offline store in Iceberg**: with **history** on (a store setting, on in the demo),
  one job per store copies every change of every row (Fluss `$changelog`) into
  `<store>__history`, a log table tiered to Iceberg through the Hive Metastore. Open tables on
  HDFS, kept as long as you like, read by Flink, Impala, Hive, Spark and pyiceberg, governed by
  the cluster's SDX: no separate offline store to run and no copy into a warehouse;
- **charts each feature over time**: a feature's **Trend** tab shows, per day, the min / mean /
  max and null % of its columns from the history, with days that break its checks flagged. The
  period is a parameter: the store's `profile_days` (default 14), or any 1 to 365 days in the tab
  (`?days=30`), the API (`.../profile?days=`), the client and the CLI;
- **shares jobs between window features**: window features over the same source and window
  that name the same **job group** run as one Flink job (`fl-<store>-g-<group>`): one read of the
  source, one window state, one slot. Each stays its own feature (aggregate, column, checks,
  versions); the seed's `bets_last_10min` and `stake_sum_10min` share `bets_10min`;
- **groups features for a model** (`/sets`): a **feature set** is a named, versioned list of
  store columns, served in one call (`GET /v1/sets/<set>/<key>`);
- **computes on-demand features**: a store's **expression columns** (`stake / nullif(avg_stake_7d, 0)`)
  are computed by the lookup API from the row and the request's parameters (`?stake=120`);
- **can log what it served**: with `SERVED_LOG_TOPIC` set, the lookup API sends every answer to
  Kafka; `seed/served_log.json` registers that topic as a source materialized into Fluss and
  Iceberg: an audit trail of what each model saw;
- **is a tool for LLM agents**: the **MCP server** on `:9053/mcp` (`mcp_server/`) puts the
  lookup API and the app behind MCP tools. Agents read features and feature sets exactly as a
  model is served them (defaults, staleness, `?stake=` expressions); people ask Claude to search
  the catalog, trace lineage, explain a value, and check health, jobs, alerts and trends. With
  `MCP_ALLOW_WRITE=1` it can also draft, validate, save and deploy features. See `docs/cdp.md`.

Definitions live in a registry (the `featurelake` database on the PostgreSQL `:5433`); a
reconciler records each job's state, checkpoints and errors every 10 s. `bin/fl.py` and
`GET /api/fl/export` / `POST /api/fl/import` move definitions as JSON. The app has **no
authentication** in this version: restrict the ports with the EC2 security group. The lookup API
can require a key: set `FEATURE_API_KEY` in `/opt/feature-lake/feature-lake.env` and restart it
(`bin/services.sh restart featureapi`); clients then send `X-API-Key`.

## The demo features

The betting demo is defined in `seed/betting.json` and imported by `install.sh` through the
app, which deploys it. Five feature jobs each write only their own columns of one row per
player; Fluss merges the partial updates. Every bet is looked up against that row the moment
it arrives and scored by two demo jobs that are not features (`flink_sql/06` and `08`).

| Feature | Job | Read from | How | Rule |
|---|---|---|---|---|
| `bets_last_10min` | `fl-player_feature_store-bets_last_10min` | bets | wizard: processing-time `COUNT` over 10 min, reset | > 8: `FRAUD_HIGH` / `BOT_VELOCITY` |
| `geo_mismatches_15min` | `fl-…-geo_mismatches_15min` | login_events | wizard: `COUNT DISTINCT country` over 15 min, reset | > 1: `FRAUD_HIGH` / `GEO_MISMATCH` |
| `current_loss_streak` | `fl-…-current_loss_streak` | bet_settlements | SQL: `MATCH_RECOGNIZE (L+ W)` | ≥ 6: `RG_ALERT` / `LOSS_STREAK` |
| `avg_stake_7d` (complete mode) | `fl-…-avg_stake_7d` | bets: Iceberg history, then the live Fluss tail | wizard: event-time `AVG` over 7 days, from history | bet > 5× average: `STAKE_SPIKE` |
| `kyc_tier`, `balance`, `lifetime_deposits` | `fl-…-player_dimensions` | PostgreSQL `players`, `player_wallets` | wizard: latest value, CDC join | context only |
| `vip_tier`, `lifecycle_stage`, `self_exclusion_requested` | `fl-…-crm_profile` | `crm_contacts`: the CRM's API, synced into Fluss every minute | wizard: latest value | context only |

The hand-written SQL they came from (`flink_sql/01..08`) stays for reference and as the SQL
editor's examples; `tests/test_sqlgen.py` checks that the app generates the same jobs.

```
 baseline-gen, outlier generator (:9050)
   │ bets · bet_settlements · login_events            players · player_wallets
   ▼                                                    ▼
 Kafka (cluster) ── fl-ingest-<topic> ──▶ Fluss log tables ──tiering (YARN)──▶ Iceberg (HMS · HDFS)
                                                │                                     │
                                                ▼                                     │ union read (avg_stake_7d)
                 one fl-player_feature_store-<feature> job per feature ◀─────────────┘
                                                │ partial-column upserts
                                                ▼
                          fluss.betting.player_feature_store ──pyfluss──▶ lookup API (:9052), inference API (:9051)
                                                │ lookup FOR SYSTEM_TIME AS OF proc_time
                                                ▼
                bets ─▶ risk-scoring-kafka-v2 ─▶ risk_scores (Kafka) ─▶ risk_score_log (PostgreSQL) ─▶ Grafana
```

## HTTP API sources

Data that lives behind a web API (a CRM, payments, support tickets, a partner's REST or
GraphQL service) becomes a source like any other: one Flink job, `fl-ingest-<source>`, pulls
the API on a schedule and upserts every record into a Fluss table by its id. Features and the
Lookup API read only Fluss; nothing calls the API at lookup time.

The job uses `connectors/flink-http-scan`, a Flink source (`'connector' = 'http-scan'`) that
keeps its sync position (the incremental cursor and the page it is on) in Flink checkpoints.
A crash or redeploy resumes at the same page; replayed records are upserts, so nothing is
duplicated. It is generic: everything is configured, presets only fill the form.

| Setting | Options |
|---|---|
| Request | URL, GET/POST/PUT, query parameters, headers, JSON body (GraphQL too) |
| Records | a path to the array: `results`, `data.orders.edges[*].node`; one JSON path per column |
| Pagination | `next_url` (Salesforce, Zendesk) · `cursor` in a query param or body field, or the last record's id (HubSpot, Stripe, Slack, GraphQL) · `offset` · `page` · `link_header` (GitHub, Shopify, Okta) · `none`; max pages per sync, an optional "has more" flag |
| Incremental sync | a cursor field in each record (timestamp, number or string); `{since}`, `{since_iso_ms}`, `{since_ms}`, `{since_s}` in the request; an overlap; restarting a query after N records for APIs that cap results (HubSpot: 10,000) |
| Limits | sync interval, max requests per second, retries on 429 and 5xx (honouring `Retry-After`) |
| Auth | none, bearer, a header, basic, OAuth2 client credentials (Salesforce's `instance_url` too) |

Secrets are references such as `${HUBSPOT_TOKEN}`, set in `/opt/feature-lake/feature-lake.env`.
The registry stores only the reference; the value is filled in when the job is submitted.
Presets: **Generic**, **HubSpot** (CRM search) and **Salesforce** (SOQL). The demo's
`crm_contacts` reads a mock HubSpot served by the outlier generator, so it needs no account.

Build the connector once (Docker): `connectors/flink-http-scan/build.sh`; `bin/render.sh`
copies it to `/opt/feature-lake/connectors/`, and each HTTP ingest job loads it with `ADD JAR`.

## Prerequisites

A Cloudera Base 7.3.2 single node deployed by cloudera-ce-aws with Flink and the Fluss server.
In cloudera-ce-aws's `config.yml`:

```yaml
single_node_enable_flink: true           # default
single_node_enable_fluss: true           # default: Fluss connector + tiering jars in Flink
single_node_enable_fluss_server: true    # NOT the default: Fluss coordinator + tablet server
single_node_fluss_datalake_enabled: true # default: tier to Iceberg through the Hive Metastore
```

If the cluster is already deployed without the Fluss server, add it from the cloudera-ce-aws
checkout:

```bash
./start.sh cluster --tags fluss
```

The Flink session needs 10 GB of YARN memory (JobManager 2 GB, TaskManager 8 GB with 16
slots, one per job), on top of the tiering service (~3 GB). `install.sh` checks YARN through
the Cloudera Manager API and, when they are lower, raises *Container Memory*
(`yarn.nodemanager.resource.memory-mb`) to 16 GB and *Container Memory Maximum*
(`yarn.scheduler.maximum-allocation-mb`) to 8 GB, then restarts YARN. It signs in as `admin`
with `12345678` by default; set your own in the environment or in
`/opt/feature-lake/feature-lake.env`:

| Variable | Default | |
|---|---|---|
| `CM_PASSWORD` · `CM_USER` · `CM_URL` | `12345678` · `admin` · `http://<node>:7180` | Cloudera Manager admin (cloudera-ce-aws `common_password`) |
| `YARN_NM_MEMORY_MB` | `16384` | minimum NodeManager Container Memory |
| `YARN_MAX_ALLOCATION_MB` | `8192` | minimum Container Memory Maximum |
| `YARN_AUTOCONFIG` | `1` | `0`: only check and warn, never change settings or restart YARN |

```bash
CM_PASSWORD='<your common_password>' ./install.sh
```

Restarting YARN stops every running YARN application; `install.sh` then starts the session
and the tiering service again, and the jobs resume from their retained checkpoints. Values
above the targets are never lowered, so reruns don't restart anything.

## Install

From the cloudera-ce-aws checkout, ssh to the node:

```bash
./start.sh ssh
```

Then on the node, as `ec2-user`:

```bash
git clone https://github.com/campossalex/cloudera-feature-lake.git && cd cloudera-feature-lake && ./install.sh
```

`install.sh` checks the cluster, creates the Kafka topics, the HDFS directories and the
PostgreSQL instance on `:5433` (with the app's `featurelake` registry), builds a Python venv,
downloads Grafana and the extra Flink jars (postgres-cdc, mysql-cdc and the MySQL driver,
JDBC and the PostgreSQL driver, avro-confluent-registry), starts the Flink YARN session and
SQL Gateway, starts the apps, imports `seed/betting.json` into the app and deploys it, then
deploys the two scoring jobs. It ends by printing the URLs.

| Command | What it does |
|---|---|
| `./install.sh` | complete mode: 4 ingest jobs (3 topics, tiered; the CRM's API), 7 features in 6 jobs, the history job, 2 scoring jobs. 13 jobs. |
| `./install.sh --simple` | simple mode: the features read Kafka directly. No lake, no `avg_stake_7d`, no Fluss log tables except the CRM's (an HTTP API source is always synced into Fluss). 8 jobs. |
| `./install.sh --services-only` | everything except the Flink jobs: define and deploy features yourself in the app |
| `./install.sh --reset` | `./uninstall.sh --data` first, then a clean install (also the way to switch modes) |
| `./uninstall.sh` | stop the apps, the SQL Gateway and the Flink session. Data stays; `./install.sh` resumes. |
| `./uninstall.sh --data` | also delete the topics, every Fluss database the app wrote to and its Iceberg tables, checkpoints, and the PostgreSQL instance (with the registry) |
| `./uninstall.sh --all` | `--data`, plus `/opt/feature-lake` |

`install.sh` is idempotent: rerun it after a `git pull`. Jobs that are already running are left
alone and missing ones are deployed; the seed import updates the definitions in place.

## Open it

The node's public hostname is printed at the end of the install. The EC2 security group
decides which ports you can reach; otherwise use an SSH tunnel.

| Port | What |
|---|---|
| 8000 | homepage: architecture, links, connection details |
| 8094 | feature store app (`/stores`, `/sources`, `/pipeline`) and SQL editor (`/`) |
| 9052 | feature lookup API (`/v1/stores/<store>/<key>`) |
| 18081 | Flink Web UI of `feature-lake-session` |
| 3000 | Grafana: risk pipeline dashboard, no login |
| 9050 | outlier generator |
| 9051 | inference API and UI |
| 8083 | Flink SQL Gateway (REST) |
| 7180 · 8888 · 9991 · 8088 | Cloudera Manager · Hue · Streams Messaging Manager · YARN |

## Demo

To load-test the pipeline, open the **Load generator** on `:9054` (also in the app's
Components list): it sets the events per second of each Kafka source (`bets`,
`bet_settlements`, `login_events`) live, shows the rate actually sent, and goes back to the
demo pace on *Reset* or after the time you choose. CDC, Fluss and HTTP sources keep their pace.

1. Open the outlier generator on `:9050` and fire each archetype, or from the node:

   ```bash
   curl -X POST http://localhost:9050/run/BOT
   ```

   | Archetype | Expect |
   |---|---|
   | `BOT` | `BOT_001`: 25 bets in about 2 minutes → `FRAUD_HIGH` / `BOT_VELOCITY` from the 9th bet |
   | `GEO` | `GEO_001`: logins from GB, then Brazil, then a bet → `FRAUD_HIGH` / `GEO_MISMATCH` |
   | `STREAK` | `STREAK_001`: 6 losses, a win, then one more bet → `RG_ALERT` / `LOSS_STREAK` |
   | `SPIKE` | `SPIKE_001`: 3 bets of about £10, then £400 → `STAKE_SPIKE` (complete mode) |

2. Look the player up in the feature store, from the SQL editor:

   ```sql
   SET 'execution.runtime-mode' = 'batch';
   SELECT * FROM fluss.betting.player_feature_store WHERE player_id = 'BOT_001';
   ```

   or through the lookup API (also the store page's *Lookup* tab), which reads the row with pyfluss:

   ```bash
   curl -s http://localhost:9052/v1/stores/player_feature_store/BOT_001
   ```

   or the inference API, which scores a bet against it:

   ```bash
   curl -s -X POST http://localhost:9051/score -H 'Content-Type: application/json' -d '{"player_id": "BOT_001", "amount": 50}'
   ```

3. Watch the alerts arrive in Grafana (`:3000`) and in PostgreSQL:

   ```bash
   sudo -u postgres psql -h /tmp -p 5433 -d betting -c "SELECT risk_level, risk_reasons, count(*) FROM risk_score_log GROUP BY 1, 2"
   ```

4. Complete mode: the event history is in Iceberg about a minute later. In Hue (Impala):

   ```sql
   INVALIDATE METADATA betting.bets;
   SELECT sport, count(*) FROM betting.bets GROUP BY sport;
   ```

   `flink_sql/07_analytics_and_monitoring.sql` has the Flink side: union reads, `bets$lake`,
   snapshots, time travel and a point-in-time training set. With the Iceberg REST Catalog
   enabled, `bin/training_set.py` builds the same training set from pyiceberg:

   ```bash
   /opt/feature-lake/venv/bin/python bin/training_set.py --hours 24 --out /tmp/train.csv
   ```

## Repository

| Path | What |
|---|---|
| `install.sh`, `uninstall.sh` | the entry points |
| `bin/common.sh` | paths, ports and helpers shared by every script |
| `bin/render.sh` | fills in the `${VAR}` placeholders from `/opt/feature-lake/feature-lake.env` |
| `bin/flink-session.sh` | `start`, `status`, `stop`: the YARN session and the SQL Gateway |
| `bin/yarn_memory.py` | checks YARN's container memory through the Cloudera Manager API; raises it and restarts YARN if needed |
| `bin/postgres.sh` | the PostgreSQL instance on `:5433` (systemd unit `feature-lake-postgres`) |
| `bin/services.sh` | `start`, `stop`, `restart`, `status` of the apps |
| `bin/submit_sql.py` | runs a SQL file through the SQL Gateway, skipping jobs that already run (`--only` picks jobs) |
| `bin/fl.py` | the app from the command line: `import`, `deploy-all`, `job-names`, `databases` |
| `bin/training_set.py` | point-in-time training set through the Iceberg REST Catalog |
| `seed/betting.json` | the demo's sources, store (history on, an on-demand `stake_ratio`), features and the `risk_model_v1` feature set, imported by `install.sh` |
| `seed/served_log.json` | optional: the lookup API's served log as a source (set `SERVED_LOG_TOPIC` first) |
| `sql-editor/featurelake/` | the app: registry, SQL generation, deploy engine, discovery, graphs, `/api/fl/` |
| `sql-editor/static/` | the SQL editor and the app's pages; `diagram.js` is the interactive diagram |
| `feature_api/` | the lookup API (`:9052`) |
| `mcp_server/` | the MCP server (`:9053/mcp`): features and operations as tools for LLM agents |
| `tests/` | `python -m unittest discover -s tests`: SQL generation (golden files), registry, API, lookup API; no cluster needed |
| `connectors/flink-http-scan/` | the HTTP API source connector (Java, Flink 1.20): `build.sh` builds and tests it in Docker |
| `flink_sql/01..08` | the original hand-written pipeline: reference, SQL editor examples, and the scoring jobs |
| `postgres/` | schema, CDC setup and the alert sink table |
| `datagen/`, `inference_service/`, `grafana/`, `homepage/` | the other apps |
| `scripts/kafka-sources.sh` | the simple-mode rewrite of 05 and 06 |
| `docs/cdp.md` | how it maps onto the cluster, gotchas, the reset runbook |

Runtime files live in `/opt/feature-lake`: `feature-lake.env`, the rendered `sql/`, `app/`,
`venv/`, `flink-conf/`, `flink-lib/`, `grafana/`, `logs/` and `run/` (pids and URLs).
