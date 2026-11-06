
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)

from src.control.logger import finish_run, start_run

STAGING_DAGS = [
    "staging_products",
    "staging_customers",
    "staging_stores",
    "staging_regions",
    "staging_promotions",
    "staging_sales",
]

CHILD_DAGS = STAGING_DAGS + ["dbt_hst", "dbt_dwh"]

with DAG(
    dag_id="full_etl",
    description="Teljes staging, HST és DWH ETL-folyamat",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "pipeline"],
) as dag:

    start = PythonOperator(
        task_id="start_run",
        python_callable=start_run,
        op_kwargs={"run_id": "{{ run_id }}"},
    )

    triggers = [
        TriggerDagRunOperator(
            task_id=f"trigger_{dag_name}",
            trigger_dag_id=dag_name,
            conf={"etl_run_id": "{{ run_id }}"},
            wait_for_completion=True,
            poke_interval=10,
            reset_dag_run=False,
        )
        for dag_name in CHILD_DAGS
    ]

    finish_success = PythonOperator(
        task_id="finish_run_success",
        python_callable=finish_run,
        op_kwargs={"run_id": "{{ run_id }}", "status": "success"},
    )

    finish_failed = PythonOperator(
        task_id="finish_run_failed",
        python_callable=finish_run,
        op_kwargs={"run_id": "{{ run_id }}", "status": "failed"},
        trigger_rule="one_failed",
    )

    previous_task = start
    for trigger in triggers:
        previous_task >> trigger
        previous_task = trigger

    previous_task >> finish_success
    [start, *triggers] >> finish_failed
