#!/usr/bin/env bash
# The betting database: a PostgreSQL instance of its own on port $PG_PORT (default 5433),
# with wal_level=logical for the Flink postgres-cdc sources. It uses the PostgreSQL binaries
# cloudera-ce-aws installed, but a separate data directory and systemd unit, so the
# instance on 5432 that serves Cloudera Manager, Hive, Hue and SMM is never touched.
#
#   bin/postgres.sh setup     # initdb + systemd unit + start + schema (idempotent)
#   bin/postgres.sh start | stop | status
#   bin/postgres.sh destroy   # stop, remove the unit and the data directory
#
# Needs sudo. Data in /var/lib/pgsql/feature-lake (the default SELinux context for
# PostgreSQL data), logs in its log/ subdirectory.
set -euo pipefail
. "$(dirname "$0")/common.sh"
cd /tmp   # sudo -u postgres cannot enter ~ec2-user; every path below is absolute

PGDATA=${FL_PGDATA:-/var/lib/pgsql/feature-lake}
UNIT=feature-lake-postgres
SQL_DIR=$REPO_DIR/postgres

pg_bin() {
  local d
  d=$(ls -d /usr/pgsql-*/bin 2>/dev/null | sort -V | tail -1 || true)
  if [ -n "$d" ] && [ -x "$d/initdb" ]; then echo "$d"; return; fi
  [ -x /usr/bin/initdb ] && { echo /usr/bin; return; }
  die "no PostgreSQL server binaries (initdb) found in /usr/pgsql-*/bin or /usr/bin"
}
PGBIN=${PG_BIN:-$(pg_bin)}

psql_su() {   # psql_su <db> [psql args...]: as the postgres OS user, over the local socket
  local db=$1; shift
  sudo -u postgres "$PGBIN/psql" -X -q -v ON_ERROR_STOP=1 -p "$PG_PORT" -h /tmp -d "$db" "$@"
}

init() {
  if sudo test -f "$PGDATA/PG_VERSION"; then ok "data directory exists: $PGDATA"; return; fi
  sudo mkdir -p "$PGDATA"
  sudo chown postgres:postgres "$PGDATA"
  sudo chmod 700 "$PGDATA"
  sudo -u postgres "$PGBIN/initdb" -D "$PGDATA" -E UTF8 --locale=C.UTF-8 \
    --auth-local=peer --auth-host=scram-sha-256 >/dev/null
  sudo -u postgres tee -a "$PGDATA/postgresql.conf" >/dev/null <<EOF

# feature-lake
port = $PG_PORT
listen_addresses = '*'
unix_socket_directories = '/tmp'
wal_level = logical
max_replication_slots = 5
max_wal_senders = 5
max_connections = 100
shared_buffers = 256MB
logging_collector = on
log_directory = 'log'
timezone = 'UTC'
EOF
  sudo -u postgres tee -a "$PGDATA/pg_hba.conf" >/dev/null <<'EOF'
# feature-lake: apps and Flink connect over TCP with a password
host    all             all             0.0.0.0/0               scram-sha-256
host    replication     all             0.0.0.0/0               scram-sha-256
EOF
  ok "initialised $PGDATA ($("$PGBIN/postgres" --version))"
}

unit() {
  sudo tee "/etc/systemd/system/$UNIT.service" >/dev/null <<EOF
[Unit]
Description=PostgreSQL for the feature-lake betting database (port $PG_PORT)
After=network.target

[Service]
Type=simple
User=postgres
Group=postgres
ExecStart=$PGBIN/postgres -D $PGDATA
ExecReload=/bin/kill -HUP \$MAINPID
KillMode=mixed
KillSignal=SIGINT
TimeoutSec=120
Restart=on-failure

[Install]
WantedBy=multi-user.target
EOF
  sudo systemctl daemon-reload
  sudo systemctl enable "$UNIT" >/dev/null 2>&1
}

start() {
  sudo systemctl start "$UNIT"
  for _ in $(seq 1 30); do
    "$PGBIN/pg_isready" -q -h /tmp -p "$PG_PORT" && { ok "PostgreSQL up on $FQDN:$PG_PORT"; return; }
    sleep 1
  done
  die "PostgreSQL on $PG_PORT did not start: sudo journalctl -u $UNIT; sudo ls $PGDATA/log"
}

schema() {
  psql_su postgres <<'EOF'
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'root') THEN
    CREATE ROLE root LOGIN CREATEDB PASSWORD 'admin1';
  END IF;
END $$;
EOF
  if [ -z "$(psql_su postgres -tAc "SELECT 1 FROM pg_database WHERE datname = 'betting'")" ]; then
    psql_su postgres -c "CREATE DATABASE betting OWNER root"
  fi
  for f in pg_betting_ddl.sql pg_betting_sink_ddl.sql pg_cdc_setup.sql; do
    psql_su betting -f - < "$SQL_DIR/$f" >/dev/null
  done
  ok "betting database ready (tables, cdc_user, publication betting_pub)"
  # The feature-store app's registry (sources, stores, features, deployments). Its tables
  # are created by the app itself (sql-editor/featurelake/registry.py).
  if [ -z "$(psql_su postgres -tAc "SELECT 1 FROM pg_database WHERE datname = 'featurelake'")" ]; then
    psql_su postgres -c "CREATE DATABASE featurelake OWNER root" >/dev/null
  fi
  ok "featurelake registry database ready"
}

case "${1:-}" in
  setup)   init; unit; start; schema ;;
  start)   start ;;
  stop)    sudo systemctl stop "$UNIT"; ok "PostgreSQL :$PG_PORT stopped" ;;
  status)  systemctl is-active "$UNIT" || true ;;
  destroy)
    sudo systemctl disable --now "$UNIT" >/dev/null 2>&1 || true
    sudo rm -f "/etc/systemd/system/$UNIT.service"; sudo systemctl daemon-reload
    sudo rm -rf "$PGDATA"
    ok "PostgreSQL :$PG_PORT removed (unit and $PGDATA)"
    ;;
  *) echo "usage: $0 setup|start|stop|status|destroy" >&2; exit 1 ;;
esac
