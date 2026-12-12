#!/usr/bin/env bash
# Start (or show, or stop) the Flink YARN session the feature store's jobs run in, and a
# Flink SQL Gateway in front of it. Idempotent: an existing session or gateway is reused.
#
#   bin/flink-session.sh start | status | stop
#
# Jars: Kafka, Fluss (connector, lake-iceberg, fs-hdfs), Iceberg and the Hive catalog are
# already in the FLINK parcel's lib/ (copied there by cloudera-ce-aws, tag flink_libs).
# This session only adds what the feature store needs on top, in $FL_HOME/flink-lib,
# shipped to YARN with -t and put on the gateway's classpath:
#   flink-sql-connector-postgres-cdc   (players / player_wallets CDC, 04_)
#   flink-connector-jdbc + postgresql  (risk_score_log sink, 06_)
#   flink-sql-connector-mysql-cdc + mysql-connector-j   (MySQL CDC sources of the app)
#   flink-sql-avro-confluent-registry  (Kafka Avro sources, against Schema Registry's
#                                       Confluent-compatible API)
#
# The JobManager REST endpoint is pinned to port $FLINK_REST_PORT (rest.bind-port), so the
# Flink UI link, the SQL editor and install.sh keep working after a YARN restart.
set -euo pipefail
. "$(dirname "$0")/common.sh"

NAME=feature-lake-session
LIB=$FL_HOME/flink-lib CONF=$FL_HOME/flink-conf GW_CONF=$FL_HOME/flink-conf-gateway
MAVEN=https://repo1.maven.org/maven2
JARS=(
  "org/apache/flink/flink-sql-connector-postgres-cdc/3.2.1/flink-sql-connector-postgres-cdc-3.2.1.jar"
  "org/apache/flink/flink-connector-jdbc/3.4.0-1.20/flink-connector-jdbc-3.4.0-1.20.jar"
  "org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"
  # MySQL CDC: since Flink CDC 3.1 the SQL connector no longer bundles the MySQL driver.
  "org/apache/flink/flink-sql-connector-mysql-cdc/3.2.1/flink-sql-connector-mysql-cdc-3.2.1.jar"
  "com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar"
  # Kafka Avro sources ('format' = 'avro-confluent').
  "org/apache/flink/flink-sql-avro-confluent-registry/1.20.1/flink-sql-avro-confluent-registry-1.20.1.jar"
  # Fluss 1.0's Iceberg integration (union reads, job E) calls Avro 1.12 APIs, but the
  # Flink parcel's lib/avro-1.11.5.jar comes first on the classpath ("NoSuchMethodError
  # LogicalTypes.timestampNanos"). Shipped jars sort ahead of lib/, so 1.12 wins.
  "org/apache/avro/avro/1.12.0/avro-1.12.0.jar"
)
mkdir -p "$LIB" "$CONF" "$RUN" "$LOGS"

# The gateway plans jobs and serializes their sources for the JobManager, so it must load
# classes from the same jars, in the same order, as the YARN containers do: the shipped
# flink-lib/ first, then lib/, each sorted. A `lib/*` wildcard has no defined order, and
# lib/ holds two Iceberg builds (Fluss's fluss-lake-iceberg and Cloudera's
# iceberg-flink-runtime): with the other one first, reading `bets$lake` fails with
# "InvalidClassException: org.apache.iceberg.BaseFile ... serialVersionUID".
gateway_classpath() {
  local cp="" j
  for j in $(ls "$LIB"/*.jar | sort) $(ls "$FLINK_HOME"/lib/*.jar | sort) "$1"; do cp+="$j:"; done
  printf '%s%s' "$cp" "$(hadoop classpath)"
}

prepare() {
  for p in "${JARS[@]}"; do
    local f; f=$LIB/$(basename "$p")
    [ -s "$f" ] || curl -fsSL -o "$f" "$MAVEN/$p" || die "download failed: $MAVEN/$p"
  done
  cp /etc/flink/conf/* "$CONF/" 2>/dev/null || true
  touch "$CONF/flink-conf.yaml"
  # The session's settings, rewritten on every start (the block is last; the last value of
  # a key wins over /etc/flink/conf's).
  sed -i '/^# feature-lake-session/,$d' "$CONF/flink-conf.yaml"
  cat >> "$CONF/flink-conf.yaml" <<EOF
# feature-lake-session
jobmanager.memory.process.size: ${FLINK_JM_MEMORY:-2g}
# One TaskManager of 8 GB on a single node; on a multi-node cluster install.sh sets 4 GB with
# 10 slots (FLINK_TM_MEMORY, FLINK_TM_SLOTS), and YARN starts as many as the jobs need.
taskmanager.memory.process.size: ${FLINK_TM_MEMORY:-8g}
taskmanager.memory.managed.fraction: 0.1
# Batch queries in the editor (07: lake reads, training sets) need a 64 MB batch-shuffle
# buffer pool from framework off-heap memory; the default 128 MB is already taken by the
# streaming jobs' clients ("Can't allocate enough direct buffer for batch shuffle").
taskmanager.memory.framework.off-heap.size: 384m
# One slot per job at parallelism 1: the demo seed runs 11 in complete mode (3 ingest jobs,
# 5 features, the store's history copy, 2 scoring jobs), plus room for features the admin
# adds, raised parallelisms, and the batch jobs of trends and editor queries.
taskmanager.numberOfTaskSlots: ${FLINK_TM_SLOTS:-20}
${FLINK_MAX_SLOTS:+slotmanager.number-of-slots.max: $FLINK_MAX_SLOTS}
# YARN gives a container one vcore per slot by default; the node has 8. Streaming jobs at
# parallelism 1 mostly wait on Kafka and Fluss, so the slots share 2 cores.
yarn.containers.vcores: 2
parallelism.default: 1
rest.bind-port: ${FLINK_REST_PORT}
table.local-time-zone: UTC
table.exec.source.idle-timeout: 5 s
# Checkpointing and the restart strategy are compiled into each job by whoever submits it.
# The restart strategy applies through the gateway (its conf is a copy of this one); the
# checkpoint interval is removed from the gateway's copy and SET per job instead.
execution.checkpointing.interval: 60s
state.backend.type: hashmap
state.checkpoints.dir: hdfs:///feature-lake/checkpoints
state.savepoints.dir: hdfs:///feature-lake/savepoints
# Keep each job's last checkpoint when it is cancelled or the session dies: the app
# (featurelake/engine.py) records it and redeploys the job from it.
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
restart-strategy.type: exponential-delay
restart-strategy.exponential-delay.initial-backoff: 10s
restart-strategy.exponential-delay.max-backoff: 2min
classloader.check-leaked-classloader: false
EOF
  # The gateway's copy has no checkpoint interval: with one, an interactive SELECT in the
  # SQL editor only returns rows at each checkpoint. Jobs get theirs from the submitter
  # (bin/submit_sql.py and the editor both SET it per job).
  rm -rf "$GW_CONF"; cp -r "$CONF" "$GW_CONF"
  # No checkpoint interval (interactive SELECTs), and no rest.bind-port: the gateway's own
  # endpoint falls back to it and would collide with the JobManager on $FLINK_REST_PORT.
  sed -i -e '/^execution.checkpointing.interval:/d' -e '/^rest.bind-port:/d' "$GW_CONF/flink-conf.yaml"
}

app_id() {
  yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | awk -v n="$NAME" '$2 == n {print $1}' | head -1
}

tracking_url() {
  yarn application -status "$1" 2>/dev/null | awk -F' : ' '/Tracking-URL/ {print $2}' | tr -d ' '
}

start_session() {
  local id; id=$(app_id)
  if [ -z "$id" ]; then
    export HADOOP_CLASSPATH=${HADOOP_CLASSPATH:-$(hadoop classpath)}
    FLINK_CONF_DIR=$CONF "$FLINK_HOME/bin/yarn-session.sh" -d -nm "$NAME" -t "$LIB" >"$LOGS/session.log" 2>&1 \
      || die "yarn-session.sh failed: see $LOGS/session.log"
    for _ in $(seq 1 60); do id=$(app_id); [ -n "$id" ] && break; sleep 3; done
  fi
  [ -n "$id" ] || die "the YARN session did not start: see $LOGS/session.log"
  echo "$id" > "$RUN/app_id"
  # Prefer the pinned port; fall back to YARN's tracking URL if it is not reachable.
  local url="http://$FQDN:$FLINK_REST_PORT"
  if ! wait_url "$url/overview" 60; then
    url=$(tracking_url "$id"); url=${url%/}
    wait_url "$url/overview" 10 || die "the session's JobManager does not answer ($url)"
    warn "JobManager not on port $FLINK_REST_PORT; using $url"
  fi
  echo "$url" > "$RUN/flink_url"
}

start_gateway() {
  if running gateway; then return; fi
  local id; id=$(cat "$RUN/app_id")
  # CSA ships no sql-gateway.sh: start the gateway's main class with Flink's classpath
  # (cloudera-ce-aws puts flink-sql-gateway-*.jar in opt/), our extra jars, and Hadoop's.
  local gw; gw=$(ls "$FLINK_HOME"/opt/flink-sql-gateway-*.jar 2>/dev/null | head -1)
  [ -n "$gw" ] || die "no flink-sql-gateway jar in $FLINK_HOME/opt (rerun cloudera-ce-aws with --tags flink_libs)"
  FLINK_CONF_DIR=$GW_CONF nohup java -Xmx1g \
    -Dlog.file="$LOGS/gateway.log" -Dlog4j.configurationFile="file:$GW_CONF/log4j-cli.properties" \
    -cp "$(gateway_classpath "$gw")" \
    org.apache.flink.table.gateway.SqlGateway \
    -Dsql-gateway.endpoint.rest.address=0.0.0.0 -Dsql-gateway.endpoint.rest.port="$GATEWAY_PORT" \
    -Dsql-gateway.endpoint.rest.bind-port="$GATEWAY_PORT" \
    -Dsql-gateway.session.idle-timeout=0 \
    -Dexecution.target=yarn-session -Dyarn.application.id="$id" \
    </dev/null >"$LOGS/gateway.out" 2>&1 &
  echo $! > "$RUN/gateway.pid"
  wait_url "http://localhost:$GATEWAY_PORT/v1/info" 40 || die "the SQL Gateway did not answer: see $LOGS/gateway.out"
}

case "${1:-}" in
  start)
    prepare; start_session
    # A gateway bound to an older session id must be restarted.
    if running gateway && [ "$(cat "$RUN/gateway.app_id" 2>/dev/null)" != "$(cat "$RUN/app_id")" ]; then
      kill "$(cat "$RUN/gateway.pid")" 2>/dev/null || true; rm -f "$RUN/gateway.pid"; sleep 2
    fi
    start_gateway; cp "$RUN/app_id" "$RUN/gateway.app_id"
    ok "YARN session $(cat "$RUN/app_id")  Flink $(cat "$RUN/flink_url")  SQL Gateway http://localhost:$GATEWAY_PORT"
    ;;
  status)
    echo "session: $(app_id || true)  flink: $(cat "$RUN/flink_url" 2>/dev/null || true)"
    if curl -fs "http://localhost:$GATEWAY_PORT/v1/info" >/dev/null; then echo "gateway: up"; else echo "gateway: down"; fi
    ;;
  stop)
    if running gateway; then kill "$(cat "$RUN/gateway.pid")" 2>/dev/null || true; fi
    id=$(app_id); if [ -n "$id" ]; then yarn application -kill "$id" >/dev/null 2>&1 || true; fi
    rm -f "$RUN/gateway.pid" "$RUN/gateway.app_id" "$RUN/app_id" "$RUN/flink_url"
    ok "Flink session and gateway stopped"
    ;;
  *) echo "usage: $0 start|status|stop" >&2; exit 1 ;;
esac
