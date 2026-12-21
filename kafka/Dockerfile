# Single Kafka broker in KRaft mode (no ZooKeeper).
FROM apache/kafka:4.1.1

# Pre-create the log directory so the named volume is owned by the Kafka user.
USER root
RUN mkdir -p /var/lib/kafka/data && chown -R appuser:appuser /var/lib/kafka
USER appuser
