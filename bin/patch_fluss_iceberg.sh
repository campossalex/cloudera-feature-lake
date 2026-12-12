#!/usr/bin/env bash
# Patch the Fluss parcel's iceberg-hive-metastore jar in place (see patch_fluss_iceberg.py),
# keeping the original in $FL_HOME/backup. Idempotent. Run as root (sudo) on the node, then
# restart the Fluss service in Cloudera Manager.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
BACKUP="${FL_HOME:-/opt/feature-lake}/backup"

shopt -s nullglob
jars=(/opt/cloudera/parcels/FLUSS-*/lib/fluss/plugins/iceberg/iceberg-hive-metastore-*.jar
      /opt/fluss/plugins/iceberg/iceberg-hive-metastore-*.jar)
[ ${#jars[@]} -gt 0 ] || { echo "no Fluss iceberg-hive-metastore jar found: nothing to patch"; exit 0; }
mkdir -p "$BACKUP"
for jar in "${jars[@]}"; do
  tmp="$(mktemp --suffix=.jar)"
  out="$(python3 "$HERE/patch_fluss_iceberg.py" "$jar" "$tmp")"
  echo "$jar: $out"
  if [[ "$out" == *"already patched"* ]]; then rm -f "$tmp"; continue; fi
  b="$BACKUP/$(echo "${jar#/opt/}" | cut -d/ -f1-3 | tr / -)-$(basename "$jar").orig"
  [ -f "$b" ] || cp -p "$jar" "$b"
  install -m 0644 -o root -g root "$tmp" "$jar"
  rm -f "$tmp"
  echo "  patched (original kept as $b): restart the Fluss servers"
  echo "PATCHED"
done
