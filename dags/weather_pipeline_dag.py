from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="weather_medallion_pipeline",
    description="Pipeline météo Bronze Silver Gold avec tests qualité",
    start_date=datetime(2026, 4, 1),
    schedule="0 6 * * *",
    catchup=False,
    tags=["architecture-donnees", "weather", "medallion"],
) as dag:

    silver_task = BashOperator(
        task_id="transform_bronze_to_silver",
        bash_command="cd /opt/airflow/dags && python silver_transform.py",
    )

    gold_task = BashOperator(
        task_id="transform_silver_to_gold",
        bash_command="cd /opt/airflow/dags && python gold_transform.py",
    )

    quality_task = BashOperator(
        task_id="run_quality_checks",
        bash_command="cd /opt/airflow/dags && python quality_checks.py",
    )

    silver_task >> gold_task >> quality_task