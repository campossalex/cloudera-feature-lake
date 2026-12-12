#!/usr/bin/env bash
# Build and test the http-scan connector in Docker (no local Java or Maven needed), and
# copy the jar to dist/, the one bin/flink-session.sh installs on the node.
#   connectors/flink-http-scan/build.sh            # test + package
#   connectors/flink-http-scan/build.sh -DskipTests
set -euo pipefail
cd "$(dirname "$0")"
docker run --rm -v "$PWD":/src -v "${HOME}/.m2":/root/.m2 -w /src maven:3.9-eclipse-temurin-21 \
  mvn -B -q package "$@"
mkdir -p dist
cp target/flink-http-scan-*.jar dist/flink-http-scan.jar
echo "built dist/flink-http-scan.jar ($(wc -c < dist/flink-http-scan.jar) bytes)"
