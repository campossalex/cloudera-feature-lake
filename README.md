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
| Apps | SQL editor and Pipeline Builder, data generators, inference API (pyfluss + ONNX), Grafana, homepage: plain processes on the node |

The cluster is built by [cloudera-ce-aws](https://github.com/campossalex/cloudera-ce-aws).
This repo runs separately: once the cluster is up, ssh to the node, clone this repo and run
`./install.sh`.

## The features

Four Flink SQL jobs each write only their own columns of one row per player; Fluss merges the
partial updates. Every bet is looked up against that row the moment it arrives and scored.

| Feature | Job | Read from | How | Rule |
|---|---|---|---|---|
| `bets_last_10min` | `jobB1-bet-velocity` | bets | processing-time `OVER` 10 min, `HOP` reset | > 8: `FRAUD_HIGH` / `BOT_VELOCITY` |
| `geo_mismatches_15min` | `jobD-geo-mismatches` | login_events | `COUNT(DISTINCT country) OVER` 15 min, reset | > 1: `FRAUD_HIGH` / `GEO_MISMATCH` |
| `current_loss_streak` | `jobC2-loss-streak` | bet_settlements | `MATCH_RECOGNIZE (L+ W)` | ≥ 6: `RG_ALERT` / `LOSS_STREAK` |
| `avg_stake_7d` (added by step 08) | `jobE-avg-stake-7d` | bets: Iceberg history, then the live Fluss tail | event-time `OVER` 7 days | bet > 5× average: `STAKE_SPIKE` |
| `kyc_tier`, `balance`, `lifetime_deposits` | `jobA-cdc-dimensions` | PostgreSQL `players`, `player_wallets` | postgres-cdc join | context only |

```
 baseline-gen, outlier generator (:9050)
   │ bets · bet_settlements · login_events            players · player_wallets
   ▼                                                    ▼
 Kafka (cluster) ── ingest-kafka-to-fluss ──▶ Fluss log tables ──tiering (YARN)──▶ Iceberg (HMS · HDFS)
                                                │                                     │
                                                ▼                                     │ union read (job E)
                         jobA (CDC) · jobB1 · jobC2 · jobD · jobE ◀──────────────────┘
                                                │ partial-column upserts
                                                ▼
                          fluss.betting.player_feature_store ──pyfluss──▶ inference API (:9051)
                                                │ lookup FOR SYSTEM_TIME AS OF proc_time
                                                ▼
                bets ─▶ risk-scoring-kafka-v2 ─▶ risk_scores (Kafka) ─▶ risk_score_log (PostgreSQL) ─▶ Grafana
```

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

The node needs about 10 GB of free YARN memory for the Flink session (JobManager 2 GB,
TaskManager 6 GB), on top of the tiering service.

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
PostgreSQL instance on `:5433`, builds a Python venv, downloads Grafana and three Flink jars
(postgres-cdc, JDBC, the PostgreSQL driver), starts the Flink YARN session and SQL Gateway,
starts the apps, and deploys the jobs. It ends by printing the URLs.

| Command | What it does |
|---|---|
| `./install.sh` | complete mode: ingest, tiering, the four feature jobs, scoring, then `avg_stake_7d` from the lake. 8 jobs. |
| `./install.sh --simple` | simple mode: the feature and scoring jobs read Kafka directly. No Fluss log tables, no lake, no step 08. 6 jobs. |
| `./install.sh --services-only` | everything except the Flink jobs: build the pipeline yourself in the Pipeline Builder |
| `./install.sh --reset` | `./uninstall.sh --data` first, then a clean install (also the way to switch modes) |
| `./uninstall.sh` | stop the apps, the SQL Gateway and the Flink session. Data stays; `./install.sh` resumes. |
| `./uninstall.sh --data` | also delete the topics, `fluss.betting`, the Iceberg tables, checkpoints and the PostgreSQL instance |
| `./uninstall.sh --all` | `--data`, plus `/opt/feature-lake` |

`install.sh` is idempotent: rerun it after a `git pull`. Jobs that are already running are left
alone and missing ones are deployed.

## Open it

The node's public hostname is printed at the end of the install. The EC2 security group
decides which ports you can reach; otherwise use an SSH tunnel.

| Port | What |
|---|---|
| 8000 | homepage: architecture, links, connection details |
| 8094 | SQL editor (`/`) and Pipeline Builder (`/pipeline`) |
| 18081 | Flink Web UI of `feature-lake-session` |
| 3000 | Grafana: risk pipeline dashboard, no login |
| 9050 | outlier generator |
| 9051 | inference API and UI |
| 8083 | Flink SQL Gateway (REST) |
| 7180 · 8888 · 9991 · 8088 | Cloudera Manager · Hue · Streams Messaging Manager · YARN |

## Demo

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

   or through the inference API, which reads the same row with pyfluss:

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
| `bin/postgres.sh` | the PostgreSQL instance on `:5433` (systemd unit `feature-lake-postgres`) |
| `bin/services.sh` | `start`, `stop`, `restart`, `status` of the apps |
| `bin/submit_sql.py` | runs a SQL file through the SQL Gateway, skipping jobs that already run |
| `bin/training_set.py` | point-in-time training set through the Iceberg REST Catalog |
| `flink_sql/01..08` | the pipeline, in order |
| `postgres/` | schema, CDC setup and the alert sink table |
| `datagen/`, `inference_service/`, `sql-editor/`, `grafana/`, `homepage/` | the apps |
| `scripts/kafka-sources.sh` | the simple-mode rewrite of 05 and 06 |
| `docs/cdp.md` | how it maps onto the cluster, gotchas, the reset runbook |

Runtime files live in `/opt/feature-lake`: `feature-lake.env`, the rendered `sql/`, `app/`,
`venv/`, `flink-conf/`, `flink-lib/`, `grafana/`, `logs/` and `run/` (pids and URLs).
