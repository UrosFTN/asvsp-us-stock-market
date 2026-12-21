"""Batch pipeline: the order of work shown on the architecture diagram.

KT2 skeleton: every task only logs what it will do. The real implementation
(download, load into HDFS, Spark jobs, curated tables) is added for KT3.
"""
import logging
from datetime import datetime

from airflow.sdk import dag, task

log = logging.getLogger(__name__)


def _not_implemented(step: str, plan: str) -> None:
    log.info("[%s] Not implemented yet (KT3). Planned: %s", step, plan)


@dag(
    dag_id="batch_pipeline",
    description="download -> raw -> transformation -> curated -> start stream processing",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # started manually, on demand (G4.2)
    max_active_runs=1,
    catchup=False,
    tags=["batch", "skeleton"],
)
def batch_pipeline():

    @task
    def download_sources():
        _not_implemented(
            "download",
            "Kaggle jakewright Parquet, Kaggle sp500_companies, World Bank inflation; "
            "use a local copy if one exists",
        )

    @task
    def load_raw_zone():
        _not_implemented("load", "upload downloaded files unchanged into HDFS /raw")

    @task
    def transform():
        _not_implemented(
            "transform",
            "Spark job raw -> /transformation: split check and correction, "
            "New York time, duplicates, Hive tables",
        )

    @task
    def build_curated_zone():
        _not_implemented(
            "curate",
            "Spark job /transformation -> Citus: 10 batch questions with window "
            "functions, dimensions, stream reference tables",
        )

    @task
    def start_stream_processing():
        _not_implemented("stream", "submit the Spark Structured Streaming application")

    (
        download_sources()
        >> load_raw_zone()
        >> transform()
        >> build_curated_zone()
        >> start_stream_processing()
    )


batch_pipeline()
