

from airflow import DAG
import pendulum
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
import os
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME")
DBT_DIR = os.environ.get("DBT_DIR")

import sys
sys.path.append(AIRFLOW_HOME)

with DAG(
    dag_id="dbt_models_clickhouse_department_and_region_summaries",
    tags=["dbt on ClickHouse"],
    default_args={'owner': 'dbt'},
    start_date=pendulum.datetime(2025, 7, 10, tz="UTC"),
    schedule_interval="0 2 * * 0",  # every sunday at 02:00 UTC
    catchup=False,  # Do not backfill, don't run any historical data
) as dag:

    wait_for_daily_dbt = ExternalTaskSensor(
        task_id="wait_for_daily_dbt",
        external_dag_id="dbt_transformation",
        external_task_id="dbt_daily_transformation",
        mode = 'poke',
        poke_interval=10,
        timeout=1200,
        allowed_states=["success"]
    )

    dbt_transformation = BashOperator(
        task_id="dbt_weekly_transformation",
        bash_command=(
            "dbt build --resource-type model "
            "--select weather_department weather_region "
            f"--project-dir {DBT_DIR}"
        )
    )

    wait_for_daily_dbt >> dbt_transformation
