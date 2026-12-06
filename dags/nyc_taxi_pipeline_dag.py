"""Apache Airflow DAG for NYC Yellow Taxi End-to-End Analytics Pipeline."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from src.analytics.run_analytics import run_analytics_pipeline
from src.ingestion.ingest_nyc_taxi import ingest_nyc_taxi_data
from src.modeling.build_warehouse import build_star_schema
from src.transformation.transform_trips import run_transformation
from src.utils.alerts import (
    dag_failure_callback,
    send_alert,
    task_failure_callback,
    task_retry_callback,
)
from src.validation.data_contract import run_validation


def _task_ingest(**context):
    return ingest_nyc_taxi_data()


def _task_validate(**context):
    # Safe failure trigger for demo & recovery testing:
    # Set Airflow Variable `simulate_failure` = "true"
    simulate_failure = (
        Variable.get("simulate_failure", default_var="false").lower() == "true"
    )
    if simulate_failure:
        raise ValueError(
            "SIMULATED FAILURE: Data Contract validation deliberately failed "
            "for monitoring & recovery demo."
        )
    metrics = run_validation()
    if metrics["pass_rate_pct"] < 70.0:
        send_alert(
            f"DAG: `nyc_taxi_end_to_end_pipeline`\n"
            f"Data quality pass rate dropped to {metrics['pass_rate_pct']}%!",
            severity="WARNING",
        )
    return metrics


def _task_transform(**context):
    return run_transformation()


def _task_load_warehouse(**context):
    return build_star_schema()


def _task_run_analytics(**context):
    summary = run_analytics_pipeline()
    ml = summary["ml_duration_prediction"]
    send_alert(
        f"DAG: `nyc_taxi_end_to_end_pipeline` COMPLETED!\n"
        f"Warehouse Rows: `{summary['warehouse_records_analyzed']:,}`\n"
        f"Model R²: `{ml['r2_score']}` | MAE: `{ml['mae_minutes']} min`\n"
        f"Anomalies Detected: `{summary['anomaly_detection']['total_anomalies']:,}`",
        severity="INFO",
    )
    return summary


with DAG(
    dag_id="nyc_taxi_end_to_end_pipeline",
    description=(
        "End-to-end NYC Yellow Taxi workflow: ingest -> validate -> transform "
        "-> DuckDB Star Schema -> ML prediction & anomaly detection"
    ),
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    on_failure_callback=dag_failure_callback,
    default_args={
        "owner": "udi-adhahaska-3324600052",
        "retries": 1,
        "retry_delay": timedelta(seconds=20),
        "on_failure_callback": task_failure_callback,
        "on_retry_callback": task_retry_callback,
    },
    tags=["final-project", "nyc-taxi", "duckdb", "ml", "monitoring"],
) as dag:
    ingest_task = PythonOperator(
        task_id="ingest_data",
        python_callable=_task_ingest,
    )
    validate_task = PythonOperator(
        task_id="validate_data",
        python_callable=_task_validate,
    )
    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=_task_transform,
    )
    warehouse_task = PythonOperator(
        task_id="load_warehouse",
        python_callable=_task_load_warehouse,
    )
    analytics_task = PythonOperator(
        task_id="run_analytics",
        python_callable=_task_run_analytics,
    )

    (ingest_task >> validate_task >> transform_task >> warehouse_task >> analytics_task)
