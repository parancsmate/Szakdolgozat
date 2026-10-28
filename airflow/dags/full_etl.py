
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)

STAGING_DAGS = [
    "staging_products",
    "staging_customers",
    "staging_stores",
    "staging_regions",
    "staging_promotions",
    "staging_sales",
]

with DAG(
    dag_id="full_etl",
    description="Teljes staging, HST és DWH ETL-folyamat",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "pipeline"],
) as dag:

    previous_task = None

    for dag_name in STAGING_DAGS:
        trigger_staging = TriggerDagRunOperator(
            task_id=f"trigger_{dag_name}",
            trigger_dag_id=dag_name,
            wait_for_completion=True,
            poke_interval=10,
            reset_dag_run=False,
        )

        if previous_task is not None:
            previous_task >> trigger_staging

        previous_task = trigger_staging

    trigger_dbt_hst = TriggerDagRunOperator(
        task_id="trigger_dbt_hst",
        trigger_dag_id="dbt_hst",
        wait_for_completion=True,
        poke_interval=10,
        reset_dag_run=False,
    )

    trigger_dbt_dwh = TriggerDagRunOperator(
        task_id="trigger_dbt_dwh",
        trigger_dag_id="dbt_dwh",
        wait_for_completion=True,
        poke_interval=10,
        reset_dag_run=False,
    )

    previous_task >> trigger_dbt_hst >> trigger_dbt_dwh
