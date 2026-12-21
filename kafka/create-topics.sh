#!/bin/bash
# Creates one topic per Alpaca event type. Run once by the kafka-init container.
set -euo pipefail

BOOTSTRAP="kafka:9092"
TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"
RETENTION_MS=86400000   # 24 hours: Kafka is a buffer, the archive lives in HDFS
PARTITIONS=3            # key = ticker, so each ticker stays in one partition

echo "Waiting for Kafka at ${BOOTSTRAP}..."
until "${TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list > /dev/null 2>&1; do
  sleep 3
done

for topic in trades quotes bars news; do
  "${TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor 1 \
    --config retention.ms="${RETENTION_MS}"
done

echo "Topics:"
"${TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list
