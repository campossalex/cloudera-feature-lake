#!/usr/bin/env bash
# Stop the feature store on the node.
#
#   ./uninstall.sh           stop the apps, the SQL Gateway and the Flink YARN session
#                            (every job in it). Data and config stay: ./install.sh resumes.
#   ./uninstall.sh --data    also delete the data: the Kafka topics and consumer groups,
#                            every Fluss database the app writes to (fluss.betting for the
#                            demo) and its Iceberg tables (the Hive database of the same
#                            name), the checkpoints, the PostgreSQL :5433 instance (with
#                            the app's registry, database featurelake), and feature-lake.env
#   ./uninstall.sh --all     --data, plus $FL_HOME (venv, Grafana, rendered files)
#   -y                       do not ask for confirmation
#
# The Fluss servers and the fluss-tiering-service YARN app belong to cloudera-ce-aws and
# are left running.
set -euo pipefail
cd "$(dirname "$0")"
. bin/common.sh

DATA=0 ALL=0 YES=0
for a in "$@"; do
  case $a in
    --data) DATA=1 ;;
    --all) DATA=1 ALL=1 ;;
    -y|--yes) YES=1 ;;
    -h|--help) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown option: $a" >&2; exit 1 ;;
  esac
done

if [ "$DATA" = 1 ] && [ "$YES" = 0 ]; then
  read -r -p "Delete the feature store's topics, Fluss tables, Iceberg tables and PostgreSQL data? Type 'delete': " r
  [ "$r" = delete ] || { echo "aborted"; exit 1; }
fi

PY=$FL_HOME/venv/bin/python

# The Fluss databases the app's registry lists (stores and materialized sources), asked
# before the app stops; `betting` when the app is not answering.
DATABASES=(betting)
if [ "$DATA" = 1 ] && [ -x "$PY" ]; then
  mapfile -t dbs < <("$PY" bin/fl.py databases 2>/dev/null || true)
  [ ${#dbs[@]} -gt 0 ] && DATABASES=("${dbs[@]}")
fi

# The Fluss databases are dropped through the SQL Gateway, so before the session goes.
if [ "$DATA" = 1 ] && [ -x "$PY" ] && curl -fs "http://localhost:$GATEWAY_PORT/v1/info" >/dev/null 2>&1; then
  fluss_leader_check
  for db in "${DATABASES[@]}"; do
    log "Dropping fluss.$db"
    GATEWAY_URL=http://localhost:$GATEWAY_PORT SQL_DIR=$FL_HOME/sql FLINK_URL=$(cat "$RUN/flink_url" 2>/dev/null || true) \
      "$PY" bin/submit_sql.py exec "DROP DATABASE IF EXISTS fluss.$db CASCADE" || warn "could not drop fluss.$db"
  done
fi

log "Stopping the apps"
bin/services.sh stop || true
log "Stopping the Flink session and SQL Gateway"
bin/flink-session.sh stop || true

[ "$DATA" = 1 ] || { ok "stopped; data kept (./install.sh to start again)"; exit 0; }

log "Deleting Kafka topics and consumer groups"
for t in bets bet_settlements login_events risk_scores risk_scores_flask; do
  kafka-topics --bootstrap-server "${KAFKA_BOOTSTRAP:-$FQDN:9092}" --delete --topic "$t" >/dev/null 2>&1 && ok "$t" || true
done
for g in $(kafka-consumer-groups --bootstrap-server "${KAFKA_BOOTSTRAP:-$FQDN:9092}" --list 2>/dev/null | grep -E '^(feature-lake\.|inference-service)' || true); do
  kafka-consumer-groups --bootstrap-server "${KAFKA_BOOTSTRAP:-$FQDN:9092}" --delete --group "$g" >/dev/null 2>&1 && ok "group $g" || true
done

log "Dropping the Iceberg tables (Hive databases ${DATABASES[*]})"
# An Impala daemon: this node, or a worker on a multi-node cluster.
IMPALA_HOST=${IMPALA_HOST:-$(detect_hosts 21050 | cut -d, -f1)}; IMPALA_HOST=${IMPALA_HOST:-$FQDN:21050}
if command -v impala-shell >/dev/null; then
  for db in "${DATABASES[@]}"; do
    impala-shell -i "$IMPALA_HOST" --protocol=hs2 -q "DROP DATABASE IF EXISTS $db CASCADE" >/dev/null 2>&1 \
      && ok "$db dropped (Impala)" || warn "Impala could not drop $db"
  done
else
  warn "impala-shell not found: drop the Hive databases ${DATABASES[*]} by hand"
fi

log "Deleting checkpoints and savepoints"
sudo -u hdfs hdfs dfs -rm -r -f -skipTrash /feature-lake >/dev/null 2>&1 && ok "/feature-lake" || true

log "Removing PostgreSQL :$PG_PORT"
bin/postgres.sh destroy || true

rm -f "$FL_HOME/feature-lake.env"
rm -rf "$FL_HOME/grafana-data"
if [ "$ALL" = 1 ]; then sudo rm -rf "$FL_HOME"; ok "removed $FL_HOME"; fi
ok "done"
