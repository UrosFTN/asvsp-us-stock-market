#!/bin/bash
# Runs once, on the first start of the metadata database (empty volume).
# One PostgreSQL server holds three separate databases for platform metadata.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" <<-SQL
  CREATE USER airflow  WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE USER hive     WITH PASSWORD '${HIVE_DB_PASSWORD}';
  CREATE USER metabase WITH PASSWORD '${METABASE_DB_PASSWORD}';

  CREATE DATABASE airflow   OWNER airflow;
  CREATE DATABASE metastore OWNER hive;
  CREATE DATABASE metabase  OWNER metabase;
SQL

echo "Created databases: airflow, metastore, metabase"
