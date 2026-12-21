# One Spark image for the master and the worker.
# The same cluster runs the batch transformer and Spark Structured Streaming.
# Based on the course reference cluster (tmiroslav97/asvsp-architecture).
FROM apache/spark:4.2.0-java17

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip curl netcat-openbsd \
    && python3 -m pip install --no-cache-dir 'numpy>=1.23,<3' \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/hadoop-conf

# Kafka connector for Structured Streaming: let spark-submit resolve the package
# and its dependencies once, then keep the jars in the image.
RUN mkdir -p /tmp/ivy \
    && /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
      --class org.apache.spark.examples.SparkPi \
      /opt/spark/examples/jars/spark-examples_2.13-4.2.0.jar 1 \
    && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ \
    && rm -rf /tmp/ivy

# PostgreSQL JDBC driver: Spark writes results and alerts into Citus (curated zone).
RUN curl --fail --location --retry 3 --output /opt/spark/jars/postgresql-42.7.8.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar

COPY config/core-site.xml /opt/hadoop-conf/core-site.xml
COPY config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV HADOOP_CONF_DIR=/opt/hadoop-conf \
    PYSPARK_PYTHON=python3

USER spark
