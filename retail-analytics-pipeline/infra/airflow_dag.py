"""
Apache Airflow DAG — Retail Analytics Pipeline Orchestration.

Schedule: Daily at 03:00 UTC

Pipeline steps:
  1. data_quality_check   — validate source file freshness
  2. spark_etl            — Bronze → Silver → Gold ETL
  3. dbt_run              — dbt model transformations
  4. dbt_test             — dbt data quality tests
  5. run_forecasts        — Prophet forecast generation
  6. anomaly_detection    — flag anomalous sales days
  7. api_health_check     — verify inference API is healthy
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

# ── Default args ──────────────────────────────────────────────────────────────

default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

# ── DAG ───────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="retail_analytics_daily",
    default_args=default_args,
    description="Daily retail analytics ETL, forecasting, and anomaly detection",
    schedule_interval="0 3 * * *",       # 03:00 UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["retail", "etl", "mlops"],
) as dag:

    # ── Step 1: Data quality gate ─────────────────────────────────────────
    check_source_freshness = FileSensor(
        task_id="check_source_data",
        filepath="data/sample/transactions.csv",
        poke_interval=60,
        timeout=600,
        mode="reschedule",
    )

    # ── Step 2: PySpark ETL ───────────────────────────────────────────────
    spark_etl = BashOperator(
        task_id="spark_etl",
        bash_command=(
            "cd {{ var.value.project_root }} && "
            "python -m app.transform.spark_etl "
            "--input data/sample --output data/processed"
        ),
    )

    # ── Step 3: dbt run ───────────────────────────────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd {{ var.value.project_root }}/dbt && dbt run --profiles-dir .",
    )

    # ── Step 4: dbt test ──────────────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd {{ var.value.project_root }}/dbt && dbt test --profiles-dir .",
    )

    # ── Step 5: Forecasting ───────────────────────────────────────────────
    def run_forecasts(**context):
        """Generate Prophet forecasts for all stores."""
        import pandas as pd
        from app.forecasting.prophet_forecaster import run_all_stores
        metrics = run_all_stores(
            transactions_path="data/sample/transactions.csv",
            horizon_days=90,
            max_stores=10,    # limit in Airflow to avoid long runtime
        )
        if len(metrics):
            avg_mape = metrics["mape"].mean()
            context["ti"].xcom_push(key="avg_mape", value=round(float(avg_mape), 2))

    forecast_task = PythonOperator(
        task_id="run_forecasts",
        python_callable=run_forecasts,
    )

    # ── Step 6: Anomaly detection ─────────────────────────────────────────
    def run_anomaly_detection(**context):
        """Run anomaly detection and log summary."""
        from app.utils.anomaly_detector import detect_from_csv
        report = detect_from_csv(
            transactions_path="data/sample/transactions.csv",
            output_path="data/processed/anomalies.csv",
        )
        context["ti"].xcom_push(
            key="anomaly_summary",
            value={
                "total_anomalies": len(report.anomalies),
                "critical":        report.by_severity.get("critical", 0),
                "anomaly_rate":    report.anomaly_rate,
            }
        )

    anomaly_task = PythonOperator(
        task_id="anomaly_detection",
        python_callable=run_anomaly_detection,
    )

    # ── Step 7: API health check ──────────────────────────────────────────
    api_health = BashOperator(
        task_id="api_health_check",
        bash_command="curl -f http://localhost:8000/health || exit 1",
    )

    # ── Dependencies ──────────────────────────────────────────────────────
    (
        check_source_freshness
        >> spark_etl
        >> dbt_run
        >> dbt_test
        >> [forecast_task, anomaly_task]
        >> api_health
    )
