from datetime import datetime, timedelta

import structlog
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from sqlalchemy import text

from ingestion.firms_batch import run_firms_batch
from ingestion.geonames_load import load_geonames
from ingestion.openmeteo_batch import run_openmeteo_batch
from transformations.t1_clustering import run_t1_clustering
from transformations.t2_weather import run_t2_weather
from transformations.t3_population import run_t3_population
from utils.db import get_engine
from utils.logging_config import configure_logging

default_args = {
    "owner": "wildfire-pipeline",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
    "email_on_retry": False,
}

_QUALITY_CHECKS = [
    (
        "enriched_incidents_have_weather",
        """
        SELECT COUNT(*) FROM fire_incidents fi
        LEFT JOIN fire_incidents_weather fiw ON fi.incident_id = fiw.incident_id
        WHERE fi.weather_enriched = TRUE AND fiw.incident_id IS NULL
        """,
    ),
    (
        "scored_incidents_have_exposure",
        """
        SELECT COUNT(*) FROM fire_incidents fi
        LEFT JOIN fire_population_exposure fpe ON fi.incident_id = fpe.incident_id
        WHERE fi.exposure_scored = TRUE AND fpe.incident_id IS NULL
        """,
    ),
    (
        "population_sum_consistency",
        """
        SELECT COUNT(*) FROM fire_population_exposure fpe
        WHERE fpe.total_exposed_population != (
            SELECT COALESCE(SUM(population), 0)
            FROM fire_population_exposure_cities fpec
            WHERE fpec.incident_id = fpe.incident_id
        )
        """,
    ),
    (
        "temperature_ordering",
        """
        SELECT COUNT(*) FROM fire_incidents_weather
        WHERE temperature_2m_max < temperature_2m_min
        """,
    ),
    (
        "detection_count_matches_array_length",
        """
        SELECT COUNT(*) FROM fire_incidents
        WHERE array_length(source_detection_ids, 1) != detection_count
        """,
    ),
]


def validate_data_quality() -> None:
    configure_logging()
    log = structlog.get_logger()
    engine = get_engine()

    try:
        with engine.connect() as conn:
            for check_name, query in _QUALITY_CHECKS:
                count = conn.execute(text(query)).scalar()
                if count:
                    log.error("quality.failed", check=check_name, violation_count=count)
                else:
                    log.info("quality.passed", check=check_name)
    except Exception as exc:
        log.error("quality.error", exc_type=type(exc).__name__, exc=str(exc))
    finally:
        engine.dispose()


with DAG(
    dag_id="v1_pipeline",
    default_args=default_args,
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["wildfire", "v1"],
) as dag:
    ingest_geonames_task = PythonOperator(
        task_id="ingest_geonames",
        python_callable=load_geonames,
    )

    ingest_firms_task = PythonOperator(
        task_id="ingest_firms_batch",
        python_callable=run_firms_batch,
        op_kwargs={"day_range": 3},
    )

    t1_task = PythonOperator(
        task_id="t1_clustering",
        python_callable=run_t1_clustering,
    )

    ingest_openmeteo_task = PythonOperator(
        task_id="ingest_openmeteo",
        python_callable=run_openmeteo_batch,
    )

    t2_task = PythonOperator(
        task_id="t2_weather_enrichment",
        python_callable=run_t2_weather,
    )

    t3_task = PythonOperator(
        task_id="t3_population_exposure",
        python_callable=run_t3_population,
        trigger_rule=TriggerRule.NONE_FAILED,
    )

    validate_task = PythonOperator(
        task_id="validate_data_quality",
        python_callable=validate_data_quality,
        trigger_rule=TriggerRule.NONE_FAILED,
    )

    ingest_firms_task >> t1_task >> ingest_openmeteo_task >> t2_task >> validate_task
    t1_task >> t3_task >> validate_task
    ingest_geonames_task >> t3_task
