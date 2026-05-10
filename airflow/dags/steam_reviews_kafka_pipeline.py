from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor


AIRFLOW_HOME = Path("/opt/airflow")
DATA_DIR = AIRFLOW_HOME / "data"
INBOX_DIR = DATA_DIR / "inbox"
DBT_PROJECT_DIR = AIRFLOW_HOME / "dbt" / "steam_reviews_dbt"
DBT_PROFILES_DIR = AIRFLOW_HOME / "dbt"


def has_csv_file() -> bool:
    return any(INBOX_DIR.glob("*.csv"))


def select_latest_csv_file() -> str:
    csv_files = sorted(
        INBOX_DIR.glob("*.csv"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )

    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {INBOX_DIR}")

    return str(csv_files[0])


with DAG(
    dag_id="steam_reviews_kafka_pipeline",
    description="Publish Steam reviews CSV files to Kafka, load Bronze with Spark, then run dbt.",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["steam-reviews", "kafka", "spark", "dbt"],
) as dag:
    wait_for_csv_file = PythonSensor(
        task_id="wait_for_csv_file",
        python_callable=has_csv_file,
        poke_interval=30,
        timeout=60 * 30,
        mode="poke",
    )

    select_input_file = PythonOperator(
        task_id="select_input_file",
        python_callable=select_latest_csv_file,
    )

    publish_csv_to_kafka = BashOperator(
        task_id="publish_csv_to_kafka",
        bash_command=(
            "cd /opt/airflow && "
            "python -m src.steam_reviews.kafka.producer "
            "--input-file '{{ ti.xcom_pull(task_ids=\"select_input_file\") }}'"
        ),
    )

    run_spark_bronze_from_kafka = BashOperator(
        task_id="run_spark_bronze_from_kafka",
        bash_command=(
            "cd /opt/airflow && "
            "python -m src.steam_reviews.spark_jobs.run_bronze_from_kafka"
        ),
    )

    run_dbt_build = BashOperator(
        task_id="run_dbt_build",
        bash_command=(
            'if [ "${RUN_DBT_BUILD:-true}" = "true" ]; then '
            f"dbt build --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR}; "
            "else echo 'Skipping dbt build because RUN_DBT_BUILD is not true'; "
            "fi"
        ),
    )

    (
        wait_for_csv_file
        >> select_input_file
        >> publish_csv_to_kafka
        >> run_spark_bronze_from_kafka
        >> run_dbt_build
    )
