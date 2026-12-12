#!/usr/bin/env bash
# The feature store's own processes, run in the background under $FL_HOME (no Docker):
#
#   editor     feature-store app + SQL editor (Flask)      :$EDITOR_PORT   (8094)
#   featureapi feature lookup API (Flask, Fluss lookups)   :$FEATURE_API_PORT (9052)
#   mcp        MCP server: the two APIs as agent tools     :$MCP_PORT (9053), path /mcp
#   datagen    baseline event generator → Kafka + Postgres; its Load generator UI on :$LOADGEN_PORT (9054)
#   outliers   outlier generator, fires archetypes (Flask) :$OUTLIERS_PORT (9050)
#   inference  inference API, Fluss lookups (Flask)        :$INFERENCE_PORT (9051)
#   grafana    Grafana OSS, risk alert dashboard           :$GRAFANA_PORT  (3000)
#   homepage   landing page with every link                :$HOMEPAGE_PORT (8000)
#
#   bin/services.sh setup                       # Python venv + Grafana distribution
#   bin/services.sh start|stop|restart [name...]   (default: all)
#   bin/services.sh status
#
# Run bin/flink-session.sh start first: the editor reads run/flink_url.
set -euo pipefail
. "$(dirname "$0")/common.sh"

ALL=(editor featureapi mcp datagen outliers inference grafana homepage)
APP=$FL_HOME/app
VENV=$FL_HOME/venv
GRAFANA_VERSION=${GRAFANA_VERSION:-11.3.0}
mkdir -p "$RUN" "$LOGS"
export TZ=UTC

setup() {
  local py=${PYTHON:-python3.11}
  command -v "$py" >/dev/null || die "$py not found (cloudera-ce-aws installs python3.11 for Hue)"
  [ -x "$VENV/bin/python" ] || "$py" -m venv "$VENV"
  "$VENV/bin/pip" install -q --upgrade pip
  "$VENV/bin/pip" install -q -r "$REPO_DIR/requirements.txt"
  # pyfluss with a settable lookup batch timeout (bin/pyfluss/build.sh): lookups in a few ms
  # instead of ~100. Without it the apps run on PyPI's pyfluss and say so in their logs.
  local whl; whl=$(ls "$REPO_DIR"/bin/pyfluss/dist/pyfluss-*-cp311-*x86_64.whl 2>/dev/null | head -1)
  if [ -n "$whl" ]; then "$VENV/bin/pip" install -q --force-reinstall --no-deps "$whl"; fi
  ok "Python venv ready: $VENV"
  local model=$FL_HOME/app/inference_service/model/risk_model.onnx
  if [ ! -f "$model" ]; then
    "$VENV/bin/python" "$FL_HOME/app/inference_service/model/train_model.py" --output "$model" >"$LOGS/train_model.log" 2>&1 \
      && ok "risk model trained: $model" || warn "model training failed (see $LOGS/train_model.log): inference uses the rule engine"
  fi
  if [ ! -x "$FL_HOME/grafana/bin/grafana" ]; then
    mkdir -p "$FL_HOME/grafana"
    curl -fsSL "https://dl.grafana.com/oss/release/grafana-$GRAFANA_VERSION.linux-amd64.tar.gz" \
      | tar -xz -C "$FL_HOME/grafana" --strip-components=1
  fi
  ok "Grafana $GRAFANA_VERSION in $FL_HOME/grafana"
}

# launch <name> <dir> <command...>: cd first, then background the process itself
# (`cd && nohup … &` would background a subshell that keeps an SSH session open).
launch() {
  local name=$1 dir=$2; shift 2
  if running "$name"; then ok "$name already running"; return; fi
  cd "$dir"
  nohup "$@" </dev/null >"$LOGS/$name.log" 2>&1 &
  echo $! > "$RUN/$name.pid"
  cd - >/dev/null
}

start_one() {
  local flink_url; flink_url=$(cat "$RUN/flink_url" 2>/dev/null || echo "http://$FQDN:$FLINK_REST_PORT")
  case $1 in
    editor)
      GATEWAY_URL=http://localhost:$GATEWAY_PORT FLINK_URL=$flink_url SQL_DIR=$FL_HOME/sql \
      LAKEHOUSE=$([ "${MODE:-complete}" = simple ] && echo 0 || echo 1) PRELOAD_DDL=false \
      YARN_RM_URL=http://$FQDN:8088 PORT=$EDITOR_PORT FEATURE_API_URL=http://localhost:$FEATURE_API_PORT \
        launch editor "$APP/sql-editor" "$VENV/bin/python" app.py
      wait_url "http://localhost:$EDITOR_PORT/api/fl/overview" 30 || warn "editor not answering: $LOGS/editor.log" ;;
    featureapi)
      # gunicorn, not Flask's server: a lookup takes ~2.5 ms instead of ~5 (Werkzeug starts a
      # thread per request). One worker: the lookuper pools and the live stats are in-process.
      PORT=$FEATURE_API_PORT PYTHONUNBUFFERED=1 launch featureapi "$APP/feature_api" \
        "$VENV/bin/gunicorn" -w 1 -k gthread --threads 16 -b "0.0.0.0:$FEATURE_API_PORT" app:app
      wait_url "http://localhost:$FEATURE_API_PORT/health" 30 || warn "feature API not answering: $LOGS/featureapi.log" ;;
    mcp)
      # MCP_TOKEN and MCP_ALLOW_WRITE come from feature-lake.env (read-only tools, no token, by default).
      FEATURELAKE_URL=http://localhost:$FEATURE_API_PORT FEATURELAKE_APP_URL=http://localhost:$EDITOR_PORT \
      FEATURELAKE_PUBLIC_APP_URL=http://$FQDN:$EDITOR_PORT MCP_PORT=$MCP_PORT \
        launch mcp "$APP/mcp_server" "$VENV/bin/python" -u server.py
      wait_url "http://localhost:$MCP_PORT/health" 30 || warn "MCP server not answering: $LOGS/mcp.log" ;;
    datagen)
      LOADGEN_PORT=$LOADGEN_PORT FEATURELAKE_APP_URL=http://localhost:$EDITOR_PORT \
        launch datagen "$APP/datagen" "$VENV/bin/python" -u baseline_generator.py
      wait_url "http://localhost:$LOADGEN_PORT/rates" 60 || warn "Load generator UI not answering: $LOGS/datagen.log" ;;
    outliers)
      launch outliers "$APP/datagen" "$VENV/bin/python" -u outliner_generator.py
      wait_url "http://localhost:$OUTLIERS_PORT/status" 20 || warn "outliers not answering: $LOGS/outliers.log" ;;
    inference)
      FLUSS_BOOTSTRAP=$FLUSS_BOOTSTRAP KAFKA_BOOTSTRAP=$KAFKA_BOOTSTRAP PORT=$INFERENCE_PORT \
        PYTHONUNBUFFERED=1 launch inference "$APP/inference_service" \
        "$VENV/bin/gunicorn" -w 1 -k gthread --threads 16 -b "0.0.0.0:$INFERENCE_PORT" app:app
      wait_url "http://localhost:$INFERENCE_PORT/health" 30 || warn "inference not answering: $LOGS/inference.log" ;;
    grafana)
      mkdir -p "$FL_HOME/grafana-data"
      launch grafana "$FL_HOME/grafana" "$FL_HOME/grafana/bin/grafana" server \
        --homepath "$FL_HOME/grafana" --config "$APP/grafana/grafana.ini"
      wait_url "http://localhost:$GRAFANA_PORT/api/health" 30 || warn "grafana not answering: $LOGS/grafana.log" ;;
    homepage)
      launch homepage "$APP/homepage" "$VENV/bin/python" -m http.server "$HOMEPAGE_PORT" --bind 0.0.0.0 ;;
    *) die "unknown service: $1 (one of: ${ALL[*]})" ;;
  esac
}

stop_one() {
  if running "$1"; then kill "$(cat "$RUN/$1.pid")" 2>/dev/null || true; fi
  rm -f "$RUN/$1.pid"
}

cmd=${1:-}; shift || true
names=("$@"); [ ${#names[@]} -gt 0 ] || names=("${ALL[@]}")
case "$cmd" in
  setup)   setup ;;
  start)   for n in "${names[@]}"; do start_one "$n"; done; ok "started: ${names[*]}" ;;
  stop)    for n in "${names[@]}"; do stop_one "$n"; done; ok "stopped: ${names[*]}" ;;
  restart) for n in "${names[@]}"; do stop_one "$n"; done; sleep 2
           for n in "${names[@]}"; do start_one "$n"; done; ok "restarted: ${names[*]}" ;;
  status)  for n in "${ALL[@]}"; do
             if running "$n"; then printf '  %-10s up   (pid %s)\n' "$n" "$(cat "$RUN/$n.pid")"
             else printf '  %-10s down\n' "$n"; fi
           done ;;
  *) echo "usage: $0 setup|start|stop|restart|status [${ALL[*]}]" >&2; exit 1 ;;
esac
