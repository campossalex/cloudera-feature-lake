#!/usr/bin/env bash
# Copy the repo's runtime pieces into $FL_HOME and fill in their ${VAR} placeholders from
# feature-lake.env. Only the variables listed in VARS are substituted, so anything else
# that looks like a variable (Fluss's `bets$lake`, shell snippets in comments) is left alone.
#
#   bin/render.sh            # complete mode
#   MODE=simple bin/render.sh
set -euo pipefail
. "$(dirname "$0")/common.sh"

VARS='${FQDN} ${KAFKA_BOOTSTRAP} ${FLUSS_BOOTSTRAP} ${HMS_URI} ${HDFS_NN} ${ICEBERG_WAREHOUSE}
${ICEBERG_REST_URI} ${PG_HOST} ${PG_PORT} ${FL_HOME} ${GRAFANA_PORT} ${EDITOR_PORT}
${FLINK_REST_PORT} ${OUTLIERS_PORT} ${INFERENCE_PORT} ${HOMEPAGE_PORT} ${GATEWAY_PORT}
${FEATURE_API_PORT} ${SCHEMA_REGISTRY_URL}'
export FQDN KAFKA_BOOTSTRAP FLUSS_BOOTSTRAP HMS_URI HDFS_NN ICEBERG_WAREHOUSE ICEBERG_REST_URI \
  PG_HOST PG_PORT FL_HOME GRAFANA_PORT EDITOR_PORT FLINK_REST_PORT OUTLIERS_PORT INFERENCE_PORT \
  HOMEPAGE_PORT GATEWAY_PORT FEATURE_API_PORT SCHEMA_REGISTRY_URL
: "${ICEBERG_REST_URI:=}"

command -v envsubst >/dev/null || die "envsubst not found: sudo dnf install -y gettext"

render() {   # render <src> <dst>
  mkdir -p "$(dirname "$2")"
  envsubst "$VARS" < "$1" > "$2"
}

mkdir -p "$FL_HOME/app" "$FL_HOME/sql"

# Apps: plain copies (rsync --delete keeps reruns clean), then the templated files.
for d in datagen inference_service sql-editor feature_api mcp_server clients homepage grafana; do
  rsync -a --delete --exclude '__pycache__' --exclude 'risk_model.onnx' "$REPO_DIR/$d/" "$FL_HOME/app/$d/"
done
# The HTTP API source connector (connectors/flink-http-scan), loaded per job with ADD JAR by
# the ingest jobs of HTTP sources: not in flink-lib, so no session restart. Built with
# connectors/flink-http-scan/build.sh; the built jar is kept in the repo's dist/.
HTTP_JAR="$REPO_DIR/connectors/flink-http-scan/dist/flink-http-scan.jar"
if [ -f "$HTTP_JAR" ]; then
  mkdir -p "$FL_HOME/connectors"
  install -m 0644 "$HTTP_JAR" "$FL_HOME/connectors/flink-http-scan.jar"
else
  echo "  note: $HTTP_JAR not built: HTTP API sources cannot sync (connectors/flink-http-scan/build.sh)" >&2
fi
# The demo's feature-store definitions, imported through the app by install.sh.
mkdir -p "$FL_HOME/seed"
render "$REPO_DIR/seed/betting.json" "$FL_HOME/seed/betting.json"
render "$REPO_DIR/datagen/configuration/configuration.ini" "$FL_HOME/app/datagen/configuration/configuration.ini"
render "$REPO_DIR/grafana/provisioning/datasources/postgres.yaml" "$FL_HOME/app/grafana/provisioning/datasources/postgres.yaml"
render "$REPO_DIR/grafana/provisioning/dashboards/dashboard.yaml" "$FL_HOME/app/grafana/provisioning/dashboards/dashboard.yaml"
render "$REPO_DIR/grafana/grafana.ini" "$FL_HOME/app/grafana/grafana.ini"
# The homepage is static; it learns the cluster FQDN and mode from this file.
cat > "$FL_HOME/app/homepage/env.js" <<EOF
window.FL = { fqdn: "$FQDN", mode: "${MODE:-complete}", icebergRestUri: "$ICEBERG_REST_URI" };
EOF

# Flink SQL. Simple mode: the feature and scoring jobs read Kafka instead of the Fluss
# log tables (scripts/kafka-sources.sh does the one-line swap).
rm -f "$FL_HOME"/sql/*.sql
for f in "$REPO_DIR"/flink_sql/*.sql; do
  b=$(basename "$f")
  if [ "${MODE:-complete}" = simple ] && [[ $b == 05_* || $b == 06_* ]]; then
    "$REPO_DIR/scripts/kafka-sources.sh" "$b" | envsubst "$VARS" > "$FL_HOME/sql/$b"
  else
    render "$f" "$FL_HOME/sql/$b"
  fi
done

# No REST Catalog detected: comment out its CREATE CATALOG (an empty uri would fail).
if [ -z "$ICEBERG_REST_URI" ] && [ -f "$FL_HOME/sql/07_analytics_and_monitoring.sql" ]; then
  f=$FL_HOME/sql/07_analytics_and_monitoring.sql
  awk '/^CREATE CATALOG iceberg_rest/{c=1} c{print "-- " $0; if ($0 ~ /^\);/) c=0; next} {print}' "$f" > "$f.tmp"
  mv "$f.tmp" "$f"
fi

ok "rendered SQL and app config into $FL_HOME (mode: ${MODE:-complete})"
