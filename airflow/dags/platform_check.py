"""Platform check: verifies that the containers of the architecture can reach each other.

It does not load or process any project data. Run it manually from the Airflow UI.
"""
import logging
from datetime import datetime

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

log = logging.getLogger(__name__)

EXPECTED_HDFS_DIRS = {"raw", "transformation", "checkpoints", "user"}

# Settings that every spark-submit from Airflow needs: the driver runs in this
# container, so the executors on the worker must be able to connect back to it.
SPARK_DRIVER_CONF = {
    "spark.driver.host": "airflow",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.memory": "512m",
    "spark.executor.memory": "512m",
    "spark.cores.max": "1",
    "spark.hadoop.fs.defaultFS": "hdfs://namenode:9000",
    "spark.sql.catalogImplementation": "hive",
    "spark.hadoop.hive.metastore.uris": "thrift://hive-metastore:9083",
}


@dag(
    dag_id="platform_check",
    description="Checks HDFS, Citus and Spark connectivity without touching project data.",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["platform"],
)
def platform_check():

    @task
    def check_hdfs() -> list[str]:
        client = WebHDFSHook(webhdfs_conn_id="webhdfs_default").get_conn()
        found = set(client.list("/"))
        missing = EXPECTED_HDFS_DIRS - found
        if missing:
            raise RuntimeError(f"Missing HDFS directories: {sorted(missing)}")
        log.info("HDFS root directories: %s", sorted(found))
        return sorted(found)

    @task
    def check_citus() -> list[str]:
        hook = PostgresHook(postgres_conn_id="citus")
        version = hook.get_first("SELECT extversion FROM pg_extension WHERE extname = 'citus'")
        tables = hook.get_records(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'curated' ORDER BY table_name"
        )
        table_names = [row[0] for row in tables]
        log.info("Citus extension version: %s", version[0] if version else "not installed")
        log.info("Curated zone tables: %s", table_names)
        return table_names

    spark_smoke_test = SparkSubmitOperator(
        task_id="check_spark",
        conn_id="spark_default",
        application="/opt/airflow/jobs/smoke_test.py",
        name="platform-check-smoke-test",
        conf=SPARK_DRIVER_CONF,
        verbose=False,
    )

    [check_hdfs(), check_citus()] >> spark_smoke_test


platform_check()
