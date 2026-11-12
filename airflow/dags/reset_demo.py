
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from src.control.reset import clear_incoming, reset_database

with DAG(
    dag_id="reset_demo",
    description="Bemutató visszaállítása: staging, HST, DWH és napló ürítése",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["demo"],
) as dag:

    reset_db = PythonOperator(
        task_id="reset_database",
        python_callable=reset_database,
    )

    clear_files = PythonOperator(
        task_id="clear_incoming",
        python_callable=clear_incoming,
    )

    reset_db >> clear_files
