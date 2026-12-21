# Hive metastore only (table catalog). HiveServer2 is not used: Spark runs all queries.
FROM apache/hive:4.2.1

# PostgreSQL JDBC driver: the metastore keeps its catalog in the shared metadata database.
USER root
RUN curl --fail --location --retry 3 --output /opt/hive/lib/postgres.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar

USER hive
