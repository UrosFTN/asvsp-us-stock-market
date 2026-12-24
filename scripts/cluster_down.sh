#!/bin/bash
# Stops all containers of every profile.
#
# Usage: ./scripts/cluster_down.sh [--volumes]
#   --volumes   also deletes the data volumes (HDFS, databases, Kafka): a full reset
set -euo pipefail

cd "$(dirname "$0")/.."

ALL_PROFILES=(--profile stream --profile replay --profile debug)

if [[ "${1:-}" == "--volumes" ]]; then
  read -r -p "Delete all data volumes (HDFS, PostgreSQL, Citus, Kafka)? [y/N] " answer
  if [[ "${answer}" =~ ^[Yy]$ ]]; then
    docker compose "${ALL_PROFILES[@]}" down --volumes
    exit 0
  fi
  echo "Volumes kept."
fi

docker compose "${ALL_PROFILES[@]}" down
