#!/usr/bin/env bash
# Deploy the real-time feature store on a Cloudera Base 7.3.2 single node built by
# cloudera-ce-aws. Run it on the node, as ec2-user (needs sudo):
#
#   git clone <this repo> cloudera-feature-lake && cd cloudera-feature-lake && ./install.sh
#
#   ./install.sh                  complete mode: Kafka → Fluss log tables (tiered to Iceberg)
#                                 → features → scoring, plus avg_stake_7d from lake history
#   ./install.sh --simple         simple mode: the feature jobs read Kafka directly, no lake
#   ./install.sh --services-only  set everything up and start the apps, deploy no Flink job
#                                 (build the pipeline yourself in the SQL editor)
#   ./install.sh --reset          ./uninstall.sh --data first, then install from scratch
#
# Idempotent: rerun it after a `git pull` to upgrade. Running jobs are left alone; missing
# ones are deployed. Cluster endpoints are detected once and kept in
# /opt/feature-lake/feature-lake.env (delete it to detect them again).
#
# Prerequisites (cloudera-ce-aws config.yml): single_node_enable_flink: true (default),
# single_node_enable_fluss: true (default) and single_node_enable_fluss_server: true.
#
# YARN memory: install.sh raises NodeManager Container Memory to 16 GB and Container
# Memory Maximum to 8 GB through the Cloudera Manager API when they are lower, then
# restarts YARN. Set in the environment or in /opt/feature-lake/feature-lake.env:
#   CM_PASSWORD=...   Cloudera Manager admin password (default 12345678); also CM_USER, CM_URL
#   YARN_NM_MEMORY_MB, YARN_MAX_ALLOCATION_MB   the targets;  YARN_AUTOCONFIG=0  check only
set -euo pipefail
cd "$(dirname "$0")"
. bin/common.sh
[ "$(id -u)" != 0 ] || die "run install.sh as ec2-user, not root (it uses sudo where it needs to): the Flink session, the apps and HDFS paths belong to the installing user"

usage() { sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }
NEW_MODE=complete SERVICES_ONLY=0 RESET=0
for a in "$@"; do
  case $a in
    --simple) NEW_MODE=simple ;;
    --services-only) SERVICES_ONLY=1 ;;
    --reset) RESET=1 ;;
    -h|--help) usage 0 ;;
    *) echo "unknown option: $a" >&2; usage 1 ;;
  esac
done

if [ "$RESET" = 1 ]; then ./uninstall.sh --data -y; fi

# ── 1. Preflight ─────────────────────────────────────────────────────────────
log "Checking the cluster on $FQDN"
need() { port_open "$FQDN" "$2" && ok "$1 :$2" || die "$1 is not reachable on $FQDN:$2 ${3:-}"; }
# Kafka: this node on a single node, the workers on a multi-node cluster.
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-$(detect_hosts 9092)}
[ -n "$KAFKA_BOOTSTRAP" ] || die "no Kafka broker on :9092 on $FQDN or on YARN's NodeManagers: set KAFKA_BOOTSTRAP in $FL_HOME/feature-lake.env"
ok "Kafka $KAFKA_BOOTSTRAP"
need ZooKeeper 2181
need "Hive Metastore" 9083
need "HDFS NameNode" 8020
need "Fluss coordinator" 9123 "- set single_node_enable_fluss_server: true in cloudera-ce-aws config.yml and run: ./start.sh cluster --tags fluss"
fluss_leader_check

# The CDH Hive Metastore client needs Apache HttpClient, which Fluss's Iceberg plugin
# does not ship (cloudera-ce-aws 2026-12): creating a tiered table then fails with
# "Failed to connect to Hive Metastore" (NoClassDefFoundError org/apache/http/...).
# Link the CDH jars into the plugin and restart the Fluss servers once.
FLUSS_ICEBERG_PLUGIN=/opt/fluss/plugins/iceberg
if [ -d "$FLUSS_ICEBERG_PLUGIN" ] && ! compgen -G "$FLUSS_ICEBERG_PLUGIN/httpclient-*.jar" >/dev/null; then
  log "Adding HttpClient to Fluss's Iceberg plugin"
  for pat in 'httpclient-4.5.*.jar' 'httpcore-4.4.*.jar'; do
    # shellcheck disable=SC2012  # plain jar names
    jar=$(ls /opt/cloudera/parcels/CDH/jars/$pat 2>/dev/null | sort -V | tail -1)
    [ -n "$jar" ] || die "no $pat in /opt/cloudera/parcels/CDH/jars"
    sudo ln -sf "$jar" "$FLUSS_ICEBERG_PLUGIN/"
  done
  sudo systemctl restart fluss-coordinator fluss-tablet
  for _ in $(seq 60); do port_open "$FQDN" 9123 && port_open "$FQDN" 9124 && break; sleep 2; done
  ok "httpclient and httpcore linked; Fluss servers restarted"
fi
# Fluss's Iceberg plugin pairs a Jackson-relocated Iceberg (fluss-lake-iceberg) with a plain
# iceberg-hive-metastore jar: changing a lake table's schema (a new column of a store's
# history table) then fails with NoSuchMethodError JsonUtil.mapper(). Relocate the jar's
# Jackson references (bin/patch_fluss_iceberg.py) and restart the Fluss servers once.
pf=$(sudo FL_HOME="$FL_HOME" "$REPO_DIR/bin/patch_fluss_iceberg.sh") || die "could not patch Fluss's Iceberg plugin: $pf"
if grep -q '^PATCHED' <<<"$pf"; then
  if systemctl list-unit-files fluss-coordinator.service >/dev/null 2>&1; then
    sudo systemctl restart fluss-coordinator fluss-tablet
    for _ in $(seq 60); do port_open "$FQDN" 9123 && port_open "$FQDN" 9124 && break; sleep 2; done
    ok "Fluss Iceberg plugin patched; Fluss servers restarted"
  else
    warn "Fluss Iceberg plugin patched: restart the Fluss service in Cloudera Manager (until then, new columns can't reach a store's history table)"
  fi
fi
[ -d "$FLINK_HOME/lib" ] || die "Flink not found in $FLINK_HOME (single_node_enable_flink: true)"
for j in fluss-flink-1.20-1.0.0.jar fluss-lake-iceberg-1.0.0.jar iceberg-flink-runtime-1.20 flink-sql-connector-kafka; do
  ls "$FLINK_HOME"/lib/"$j"* >/dev/null 2>&1 || die "$j missing in $FLINK_HOME/lib: rerun cloudera-ce-aws with ./start.sh cluster --tags flink_libs"
done
ok "Flink parcel with the Fluss, Iceberg and Kafka jars"
yarn node -list >/dev/null 2>&1 || die "YARN does not answer (yarn node -list)"
# YARN memory. A single node: the session needs an 8 GB TaskManager container and, with the
# tiering service, ~13 GB in all; Cloudera Manager's defaults are smaller, so raise them and
# restart YARN if needed (bin/yarn_memory.py; CM_PASSWORD, YARN_AUTOCONFIG=0).
# Several NodeManagers: smaller TaskManagers (FLINK_TM_MEMORY, FLINK_TM_SLOTS) that YARN
# spreads over the workers as jobs need slots, so YARN's settings are left alone.
read -r YARN_NODES YARN_NODE_MB < <(yarn_nodes)
if [ "${YARN_NODES:-0}" -gt 1 ]; then
  FLINK_TM_MEMORY=${FLINK_TM_MEMORY:-4g} FLINK_TM_SLOTS=${FLINK_TM_SLOTS:-10}
  YARN_AUTOCONFIG=skip
  # How many TaskManagers fit: YARN's memory less the JobManager (2 GB) and the tiering
  # service (~4 GB). The app counts these slots as available; Flink starts no more.
  if [ -z "${FLINK_MAX_SLOTS:-}" ]; then
    FLINK_MAX_SLOTS=$(( (YARN_NODES * YARN_NODE_MB - 6144) / (${FLINK_TM_MEMORY%g} * 1024) * FLINK_TM_SLOTS ))
    [ "$FLINK_MAX_SLOTS" -ge "$FLINK_TM_SLOTS" ] || FLINK_MAX_SLOTS=$FLINK_TM_SLOTS
  fi
fi
yrc=0
if [ "${YARN_AUTOCONFIG:-1}" = skip ]; then
  yout="  $YARN_NODES NodeManagers, the largest ${YARN_NODE_MB} MB: TaskManagers of $FLINK_TM_MEMORY with $FLINK_TM_SLOTS slots each, up to ${FLINK_MAX_SLOTS:-?} slots [ok]"
  tm_mb=$(( ${FLINK_TM_MEMORY%g} * 1024 ))
  [ "${YARN_NODE_MB:-0}" -ge "$tm_mb" ] || { yout="NodeManagers have ${YARN_NODE_MB} MB, less than a $FLINK_TM_MEMORY TaskManager: lower FLINK_TM_MEMORY in $FL_HOME/feature-lake.env"; yrc=3; }
else
  yout=$(FQDN=$FQDN python3 bin/yarn_memory.py 2>&1) || yrc=$?
fi
case $yrc in
  0)  ok "YARN memory: $(echo "$yout" | sed 's/ *\[ok\]//' | paste -sd ';' - | sed 's/;/; /g')" ;;
  10) echo "$yout" | sed 's/^/    /'
      for _ in $(seq 36); do
        yarn node -list 2>/dev/null | grep -q RUNNING && break; sleep 5
      done
      yarn node -list 2>/dev/null | grep -q RUNNING || die "no YARN NodeManager RUNNING 3 min after the restart"
      ok "raised YARN memory and restarted YARN" ;;
  *)  echo "$yout" | sed 's/^/    /' >&2
      warn "YARN memory not checked or not changed (see above); the Flink session may not fit" ;;
esac
avail=$(curl -fs "http://$FQDN:8088/ws/v1/cluster/metrics" | python3 -c 'import json,sys; print(json.load(sys.stdin)["clusterMetrics"]["availableMB"])' 2>/dev/null || echo 0)
if yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | grep -q feature-lake-session; then
  ok "YARN: ${avail} MB free (the Flink session is already running)"
elif [ "$avail" -lt 10240 ]; then
  warn "YARN has ${avail} MB free; the session needs 10 GB (JM 2g + TM 8g): stop other YARN applications"
else ok "YARN: ${avail} MB free"; fi
for t in curl rsync envsubst java hadoop kafka-topics; do command -v $t >/dev/null || die "$t not found"; done
PYTHON=${PYTHON:-$(command -v python3.11 || command -v python3.12 || true)}
[ -n "$PYTHON" ] || die "python3.11 not found"

# Everything under $FL_HOME belongs to the installing user (an earlier run as root would
# leave subdirectories this user cannot write).
sudo mkdir -p "$FL_HOME" && sudo chown -R "$(id -un):$(id -gn)" "$FL_HOME"
mkdir -p "$RUN" "$LOGS"

# ── 2. Environment file ──────────────────────────────────────────────────────
if [ ! -f "$FL_HOME/feature-lake.env" ]; then
  log "Writing $FL_HOME/feature-lake.env"
  # Optional: Cloudera's Iceberg REST Catalog (Hive Metastore > "Enable REST Catalog
  # Service", default port 8090). Used for reads only; skipped when it does not answer.
  rest=${ICEBERG_REST_URI:-}
  if [ -z "$rest" ]; then
    for p in "" /icecli /iceberg /hms; do
      code=$(curl -s -o /dev/null -w '%{http_code}' "http://$FQDN:8090$p/v1/config" || true)
      if [ "$code" = 200 ] || [ "$code" = 401 ]; then rest="http://$FQDN:8090$p"; break; fi
    done
  fi
  if [ -n "$rest" ]; then ok "Iceberg REST Catalog at $rest"; else ok "Iceberg REST Catalog not enabled (optional; reads go through the Hive Metastore)"; fi
  cat > "$FL_HOME/feature-lake.env" <<EOF
# Written by install.sh on $(date -u +%FT%TZ). Edit and rerun ./install.sh to apply.
MODE=$NEW_MODE
FQDN=$FQDN
KAFKA_BOOTSTRAP=$KAFKA_BOOTSTRAP
FLUSS_BOOTSTRAP=$FQDN:9123
HMS_URI=thrift://$FQDN:9083
HDFS_NN=hdfs://$FQDN:8020
ICEBERG_WAREHOUSE=hdfs://$FQDN:8020/warehouse/tablespace/external/hive
ICEBERG_REST_URI=$rest
PG_HOST=$FQDN
PG_PORT=$PG_PORT
PYTHON=$PYTHON
GATEWAY_PORT=$GATEWAY_PORT
EDITOR_PORT=$EDITOR_PORT
FLINK_REST_PORT=$FLINK_REST_PORT
GRAFANA_PORT=$GRAFANA_PORT
HOMEPAGE_PORT=$HOMEPAGE_PORT
OUTLIERS_PORT=$OUTLIERS_PORT
LOADGEN_PORT=$LOADGEN_PORT
INFERENCE_PORT=$INFERENCE_PORT
FEATURE_API_PORT=$FEATURE_API_PORT
SCHEMA_REGISTRY_URL=$SCHEMA_REGISTRY_URL
# The Flink session's TaskManagers (empty: 8g with 20 slots, one per node).
FLINK_TM_MEMORY=${FLINK_TM_MEMORY:-}
FLINK_TM_SLOTS=${FLINK_TM_SLOTS:-}
FLINK_MAX_SLOTS=${FLINK_MAX_SLOTS:-}
YARN_AUTOCONFIG=${YARN_AUTOCONFIG:-}
# Secrets of HTTP API sources: a source refers to them as \${NAME}; they are filled in only
# when its ingest job is submitted, never stored in the registry. For example:
# HUBSPOT_TOKEN=pat-eu1-...
# SALESFORCE_CLIENT_ID=...
# SALESFORCE_CLIENT_SECRET=...
EOF
fi
set -a; . "$FL_HOME/feature-lake.env"; set +a
if [ "$MODE" != "$NEW_MODE" ]; then
  hint="./install.sh --reset"; [ "$NEW_MODE" = simple ] && hint="$hint --simple"
  die "installed in $MODE mode; switching to $NEW_MODE needs a clean slate: $hint"
fi
export MODE PYTHON

# ── 3. Render SQL and app config ─────────────────────────────────────────────
log "Rendering SQL and app config ($MODE mode)"
bin/render.sh

# ── 4. HDFS ──────────────────────────────────────────────────────────────────
log "Preparing HDFS"
U=$(id -un)
sudo -u hdfs hdfs dfs -mkdir -p "/user/$U" /feature-lake/checkpoints /feature-lake/savepoints
sudo -u hdfs hdfs dfs -chown "$U" "/user/$U"
sudo -u hdfs hdfs dfs -chown -R "$U:hadoop" /feature-lake
ok "/user/$U, /feature-lake/{checkpoints,savepoints}"

# ── Schema Registry ──────────────────────────────────────────────────────────
# bet_settlements is Avro: the generators register its schema in the cluster's Cloudera
# Schema Registry service and Flink reads it through the registry's Confluent-compatible API.
log "Checking Cloudera Schema Registry"
code=$(curl -s -o /dev/null -w '%{http_code}' -m 10 "$SCHEMA_REGISTRY_URL/api/v1/schemaregistry/schemas" || true)
case $code in
  200) ok "Schema Registry at $SCHEMA_REGISTRY_URL" ;;
  401|403) die "Schema Registry at $SCHEMA_REGISTRY_URL needs authentication (HTTP $code): this install expects the unsecured single-node registry" ;;
  *) die "Schema Registry not reachable at $SCHEMA_REGISTRY_URL (HTTP ${code:-none}): enable the Schema Registry service in Cloudera Manager, or set SCHEMA_REGISTRY_URL in $FL_HOME/feature-lake.env" ;;
esac

# ── 5. Kafka topics ──────────────────────────────────────────────────────────
log "Creating Kafka topics"
# One replica per broker, up to 3.
KAFKA_RF=$(tr ',' '\n' <<<"$KAFKA_BOOTSTRAP" | grep -c .); [ "$KAFKA_RF" -le 3 ] || KAFKA_RF=3
existing=$(kafka-topics --bootstrap-server "$KAFKA_BOOTSTRAP" --list 2>/dev/null || true)
for t in bets bet_settlements login_events risk_scores risk_scores_flask; do
  if grep -qx "$t" <<<"$existing"; then ok "$t (exists)"; continue; fi
  kafka-topics --bootstrap-server "$KAFKA_BOOTSTRAP" --create --topic "$t" \
    --partitions 4 --replication-factor "$KAFKA_RF" >/dev/null 2>&1 && ok "$t" || die "could not create topic $t"
done

# ── 6. PostgreSQL :5433 ──────────────────────────────────────────────────────
log "PostgreSQL for the betting database (port $PG_PORT)"
bin/postgres.sh setup

# ── 7. Python venv, Grafana ──────────────────────────────────────────────────
log "Python venv and Grafana"
bin/services.sh setup

# ── 8. Flink session + SQL Gateway ───────────────────────────────────────────
log "Flink YARN session and SQL Gateway"
bin/flink-session.sh start
FLINK_URL=$(cat "$RUN/flink_url")
export GATEWAY_URL=http://localhost:$GATEWAY_PORT FLINK_URL SQL_DIR=$FL_HOME/sql

# ── 9. Fluss tiering service (complete mode) ─────────────────────────────────
# Keeps one working tiering service on YARN: submits it when none runs, and replaces one
# that fails on the Avro clash. That failure only shows once a tiered table exists, so
# this runs again after the jobs are deployed (step 11).
ensure_tiering() {
  local tid
  tid=$(python3 bin/tiering_app.py "http://$FQDN:8088" || true)
  if [[ $tid == *avro-broken ]]; then
    # Submitted without Avro 1.12 (e.g. by cloudera-ce-aws): it fails on every tiering
    # round and never commits. Replace it.
    warn "tiering service ${tid%% *} fails on the Avro 1.11/1.12 clash: replacing it"
    sudo -u flink yarn application -kill "${tid%% *}" >/dev/null 2>&1 || true
    tid=
  fi
  if [ -n "$tid" ]; then
    ok "Fluss tiering service is running on YARN ($tid)"
  else
    # The submission cloudera-ce-aws makes (single_node_fluss_start_tiering), plus Avro
    # 1.12: Fluss's Iceberg writer needs it and the parcel's lib/avro-1.11.5.jar would win.
    # CSA's `flink run -t yarn-per-job` ignores -D options (yarn.ship-files and
    # yarn.application.name never apply), so use the YARN CLI flags: -yt ships a directory,
    # localized as avro-lib/, which sorts ahead of lib/ on the container classpath.
    AVRO_LIB=$FL_HOME/avro-lib
    mkdir -p "$AVRO_LIB"
    [ -s "$AVRO_LIB/avro-1.12.0.jar" ] || cp /opt/cloudera/parcels/CDH/jars/avro-1.12.0.jar "$AVRO_LIB/" 2>/dev/null \
      || curl -fsSL -o "$AVRO_LIB/avro-1.12.0.jar" https://repo1.maven.org/maven2/org/apache/avro/avro/1.12.0/avro-1.12.0.jar
    chmod 755 "$AVRO_LIB"; chmod 644 "$AVRO_LIB"/*.jar
    # shellcheck disable=SC2024  # the log is ours (ec2-user), only the submission runs as flink
    sudo -u flink bash -lc "cd /tmp && flink run -m yarn-cluster -d -ynm fluss-tiering-service -yt $AVRO_LIB \
      $FLINK_HOME/opt/fluss-flink-tiering-1.0.0.jar \
      --fluss.bootstrap.servers $FLUSS_BOOTSTRAP --datalake.format iceberg \
      --datalake.iceberg.type hive --datalake.iceberg.uri $HMS_URI \
      --datalake.iceberg.warehouse $ICEBERG_WAREHOUSE" >"$LOGS/tiering-submit.log" 2>&1 \
      && ok "submitted the Fluss tiering service" \
      || warn "could not submit the tiering service: see $LOGS/tiering-submit.log (job E will only see what Fluss holds)"
  fi
}
if [ "$MODE" = complete ]; then
  log "Fluss tiering service"
  ensure_tiering
fi

# ── 10. Apps ─────────────────────────────────────────────────────────────────
log "Starting the apps"
bin/services.sh start

# ── 11. Flink jobs ───────────────────────────────────────────────────────────
PY=$FL_HOME/venv/bin/python
if [ "$SERVICES_ONLY" = 1 ]; then
  log "--services-only: no Flink job deployed. Define features in the app (/stores)."
else
  # The features are defined in the app (seed/betting.json) and deployed by it: the app
  # creates the Fluss tables, sets the HDFS ACLs for tiering, and submits one job per
  # materialized source and per feature. The two scoring jobs are not features: they
  # still come from the SQL files. Simple mode: no Fluss log tables and no lake, so no
  # ingest jobs and no feature that needs 7 days of history (avg_stake_7d).
  log "Importing the feature-store definitions (seed/betting.json)"
  SIMPLE=$([ "$MODE" = simple ] && echo --simple || true)
  $PY bin/fl.py import "$FL_HOME/seed/betting.json" $SIMPLE
  log "Deploying the feature store through the app"
  $PY bin/fl.py deploy-all --all || warn "some jobs did not deploy: see the feature store pages (/stores)"
  log "Deploying the scoring jobs"
  if [ "$MODE" = complete ]; then
    # 06 holds both scorers; v2 (08, with STAKE_SPIKE) replaces the first one: two
    # scorers would double every score.
    $PY bin/submit_sql.py run --only risk-score-log-postgres 06_risk_scoring_inference.sql
    $PY bin/submit_sql.py run --only risk-scoring-kafka-v2 08_add_feature_avg_stake.sql
    SCORING=(risk-score-log-postgres risk-scoring-kafka-v2)
  else
    $PY bin/submit_sql.py run --only risk-scoring-kafka,risk-score-log-postgres 06_risk_scoring_inference.sql
    SCORING=(risk-scoring-kafka risk-score-log-postgres)
  fi
  mapfile -t FEATURE_JOBS < <($PY bin/fl.py job-names)
  EXPECTED=("${FEATURE_JOBS[@]}" "${SCORING[@]}")
  log "Waiting for ${#EXPECTED[@]} jobs to be RUNNING"
  $PY bin/submit_sql.py wait "${EXPECTED[@]}"

  if [ "$MODE" = complete ]; then
    # Step 9 can't tell a tiering service that fails on the Avro clash until it has a
    # tiered table to work on: wait for the first Iceberg snapshot (a round every ~30 s),
    # replacing the service if it breaks meanwhile.
    log "Checking that tiering reaches Iceberg"
    lake_ok=0
    for _ in $(seq 24); do
      if $PY bin/fl.py lake-snapshots 2>/dev/null | awk '$3 > 0 {found=1} END {exit !found}'; then
        lake_ok=1; break
      fi
      if [[ $(python3 bin/tiering_app.py "http://$FQDN:8088" || true) == *avro-broken ]]; then ensure_tiering; fi
      sleep 15
    done
    if [ "$lake_ok" = 1 ]; then ok "Iceberg snapshots are being committed"
    else warn "no Iceberg snapshot after 6 min: check the tiering service in the YARN UI (bin/tiering_app.py)"; fi
  fi
fi

# ── 12. Done ─────────────────────────────────────────────────────────────────
tok=$(curl -fs -m 2 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token || true)
PUB=$(curl -fs -m 2 -H "X-aws-ec2-metadata-token: $tok" http://169.254.169.254/latest/meta-data/public-hostname || true)
H=${PUB:-$FQDN}
cat <<EOF

  Real-time feature store is up ($MODE mode).

  Homepage           http://$H:$HOMEPAGE_PORT
  Feature store app  http://$H:$EDITOR_PORT/stores   (sources: /sources, diagram: /pipeline,
                                                     SQL editor: /)
  Feature sets       http://$H:$EDITOR_PORT/sets
  Feature lookup API http://$H:$FEATURE_API_PORT     (curl .../v1/stores/player_feature_store/BOT_001)
  Flink UI           http://$H:$FLINK_REST_PORT
  Grafana            http://$H:$GRAFANA_PORT
  Outlier generator  http://$H:$OUTLIERS_PORT
  Load generator     http://$H:$LOADGEN_PORT     (events/s of the Kafka sources, live)
  Inference API      http://$H:$INFERENCE_PORT       (curl .../features/BOT_001)
  Cloudera Manager   http://$H:7180     Hue http://$H:8888     SMM http://$H:9991

  MCP server         http://$H:$MCP_PORT/mcp   (tools for LLM agents; $([ -n "${MCP_TOKEN:-}" ] && echo "bearer token MCP_TOKEN" || echo "no token: set MCP_TOKEN in $FL_HOME/feature-lake.env"))
  Lookup API key     $([ -n "${FEATURE_API_KEY:-}" ] && echo "required (X-API-Key, FEATURE_API_KEY)" || echo "none: set FEATURE_API_KEY in $FL_HOME/feature-lake.env to require one")
  Job alerts         http://$H:$EDITOR_PORT/alerts$([ -n "${ALERT_WEBHOOK_URL:-}" ] && echo "   (and the webhook)" || echo "   (set ALERT_WEBHOOK_URL for Slack)")

  Status:  bin/services.sh status · bin/flink-session.sh status · $PY bin/submit_sql.py jobs
  Logs:    $LOGS
EOF
