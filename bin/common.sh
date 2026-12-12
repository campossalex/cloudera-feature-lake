# shellcheck shell=bash disable=SC2034  # globals used by the scripts that source this file
# Sourced by every script in bin/ and by install.sh / uninstall.sh.
#
# Runtime layout, all under $FL_HOME (default /opt/feature-lake):
#   feature-lake.env   cluster endpoints and ports, written once by install.sh (kept on rerun;
#                      delete it to detect the cluster again)
#   sql/               flink_sql/*.sql with ${VAR} placeholders filled in (bin/render.sh)
#   app/               datagen, inference_service, sql-editor, homepage, grafana provisioning
#   flink-conf/        /etc/flink/conf plus the session's settings (bin/flink-session.sh)
#   flink-lib/         extra jars shipped to the YARN session (Postgres CDC, JDBC)
#   venv/              Python 3.11 virtualenv for every Python app
#   grafana/           Grafana OSS distribution
#   pgdata/            the betting PostgreSQL instance (bin/postgres.sh)
#   run/ logs/         pid files, the session's app id and URLs; process logs

FL_HOME=${FL_HOME:-/opt/feature-lake}
REPO_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
FLINK_HOME=${FLINK_HOME:-/opt/cloudera/parcels/FLINK/lib/flink}
RUN=$FL_HOME/run
LOGS=$FL_HOME/logs

# set -a: every variable in the env file is exported to the processes started from here.
if [ -f "$FL_HOME/feature-lake.env" ]; then set -a; . "$FL_HOME/feature-lake.env"; set +a; fi

FQDN=${FQDN:-$(hostname -f)}
GATEWAY_PORT=${GATEWAY_PORT:-8083}
EDITOR_PORT=${EDITOR_PORT:-8094}
FLINK_REST_PORT=${FLINK_REST_PORT:-18081}
GRAFANA_PORT=${GRAFANA_PORT:-3000}
HOMEPAGE_PORT=${HOMEPAGE_PORT:-8000}
OUTLIERS_PORT=${OUTLIERS_PORT:-9050}
INFERENCE_PORT=${INFERENCE_PORT:-9051}
PG_PORT=${PG_PORT:-5433}
PG_HOST=${PG_HOST:-$FQDN}
FEATURE_API_PORT=${FEATURE_API_PORT:-9052}
MCP_PORT=${MCP_PORT:-9053}
LOADGEN_PORT=${LOADGEN_PORT:-9054}
SCHEMA_REGISTRY_URL=${SCHEMA_REGISTRY_URL:-http://$FQDN:7788}
# The feature-store registry (bin/postgres.sh creates the database, the app its tables).
FEATURELAKE_DB=${FEATURELAKE_DB:-postgresql://root:admin1@$PG_HOST:$PG_PORT/featurelake}
export FEATURE_API_PORT MCP_PORT SCHEMA_REGISTRY_URL FEATURELAKE_DB

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '    \033[32mok\033[0m %s\n' "$*"; }
warn() { printf '    \033[33mwarn\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31mERROR\033[0m %s\n' "$*" >&2; exit 1; }

port_open() { (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; }
running()   { [ -f "$RUN/$1.pid" ] && kill -0 "$(cat "$RUN/$1.pid")" 2>/dev/null; }

# Fluss 1.0's coordinator gives up leadership when its ZooKeeper session expires (a long
# GC or ZooKeeper stall) and never stands for election again: port 9123 stays open, but
# every client then fails with "NotCoordinatorLeaderException: This coordinator server
# is not the current leader". The leader registers /fluss/coordinators/active; when that
# znode is missing, restart the coordinator.
fluss_leader_check() {
  command -v zookeeper-client >/dev/null || return 0
  zookeeper-client -server "$FQDN:2181" stat /fluss/coordinators/active 2>&1 | grep -q 'Node does not exist' || return 0
  warn "the Fluss coordinator is not the leader (ZooKeeper session expired?): restarting it"
  if ! systemctl cat fluss-coordinator >/dev/null 2>&1; then
    # Newer cloudera-ce-aws runs Fluss as a Cloudera Manager service, not a systemd unit.
    die "restart the Fluss Coordinator role in Cloudera Manager (Fluss > Instances), then rerun"
  fi
  sudo systemctl restart fluss-coordinator
  for _ in $(seq 30); do
    sleep 2
    zookeeper-client -server "$FQDN:2181" stat /fluss/coordinators/active 2>&1 | grep -q 'Node does not exist' || { ok "Fluss coordinator is leader again"; return 0; }
  done
  die "the Fluss coordinator did not become leader: see /var/log/fluss/"
}

# The cluster's hosts: this node, then YARN's NodeManagers. On a multi-node cluster Kafka,
# the Fluss tablet servers, Impala and the Flink containers run on the workers.
cluster_hosts() {
  { echo "$FQDN"
    curl -fs -m 10 "http://$FQDN:8088/ws/v1/cluster/nodes" 2>/dev/null | python3 -c '
import json, sys
for n in (json.load(sys.stdin).get("nodes") or {}).get("node") or []:
    print(n["nodeHostName"])' 2>/dev/null
  } | awk 'NF && !seen[$0]++'
}
# The hosts with a port open, comma-separated as host:port ("" if none): detect_hosts 9092
detect_hosts() {
  local out="" h
  for h in $(cluster_hosts); do
    (timeout 3 bash -c "exec 3<>/dev/tcp/$h/$1") 2>/dev/null && out="$out${out:+,}$h:$1"
  done
  echo "$out"
}
# YARN's NodeManagers as "<count> <largest memory in MB>" ("0 0" if YARN does not answer).
yarn_nodes() {
  curl -fs -m 10 "http://$FQDN:8088/ws/v1/cluster/nodes" 2>/dev/null | python3 -c '
import json, sys
ns = [n for n in (json.load(sys.stdin).get("nodes") or {}).get("node") or [] if n.get("state") == "RUNNING"]
print(len(ns), max([n.get("usedMemoryMB", 0) + n.get("availMemoryMB", 0) for n in ns] or [0]))' 2>/dev/null || echo "0 0"
}

# Wait until a URL answers (curl -f), up to $2 tries 2 s apart.
wait_url() {
  local url=$1 tries=${2:-30}
  for _ in $(seq 1 "$tries"); do curl -fs -o /dev/null "$url" && return 0; sleep 2; done
  return 1
}
