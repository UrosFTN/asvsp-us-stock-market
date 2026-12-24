#!/bin/bash
# Starts the architecture, or one part of it, with Docker Compose profiles.
#
# Usage: ./scripts/cluster_up.sh [batch|stream|replay|all]
#   batch   base platform: HDFS, Spark, Hive metastore, PostgreSQL, Citus, Airflow, Metabase
#   stream  batch + Kafka + both Alpaca producers
#   replay  batch + Kafka + replayer (instead of the live producers)
#   all     batch + stream + Kafka UI (for the demo)
set -euo pipefail

cd "$(dirname "$0")/.."

MODE="${1:-all}"

if [[ ! -f .env ]]; then
  echo "ERROR: .env not found. Create it first: cp .env.example .env" >&2
  exit 1
fi

case "${MODE}" in
  batch)  PROFILES=() ;;
  stream) PROFILES=(--profile stream) ;;
  replay) PROFILES=(--profile replay) ;;
  all)    PROFILES=(--profile stream --profile debug) ;;
  *)
    echo "Usage: $0 [batch|stream|replay|all]" >&2
    exit 1
    ;;
esac

echo "> Starting mode: ${MODE}"
docker compose "${PROFILES[@]}" up -d --build

echo
echo "> Containers:"
docker compose "${PROFILES[@]}" ps --format "table {{.Name}}\t{{.Status}}"

cat <<'EOF'

> Web interfaces:
  HDFS NameNode   http://localhost:9870
  Spark master    http://localhost:8000
  Airflow         http://localhost:8080
  Metabase        http://localhost:3000
  Kafka UI        http://localhost:8092   (mode "all" only)

> Memory use: docker stats --no-stream
EOF
