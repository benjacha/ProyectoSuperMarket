"""DAG de orquestacion para el pipeline Super-Market."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor


DEFAULT_ARGS = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="global_mart_consolidation_pipeline",
    default_args=DEFAULT_ARGS,
    description="Pipeline de Consolidacion Omnicanal Super-Market",
    schedule_interval="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["super_market", "sales", "consolidation"],
) as dag:
    extract_and_transform_silver = BashOperator(
        task_id="extract_and_transform_silver",
        bash_command="cd /opt/airflow && python beam/pipeline.py",
    )

    sensor_silver_data = FileSensor(
        task_id="sensor_silver_data",
        filepath="/opt/airflow/data/silver_layer.parquet",
        poke_interval=30,
        timeout=600,
        mode="poke",
    )

    load_and_model_gold = BashOperator(
        task_id="load_and_model_gold",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt seed --profiles-dir . && "
            "dbt run --profiles-dir . && "
            "dbt test --profiles-dir ."
        ),
    )

    extract_and_transform_silver >> sensor_silver_data >> load_and_model_gold
