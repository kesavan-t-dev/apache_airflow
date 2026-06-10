from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

from scripts.read_excel import read_excel
from scripts.load_staging import load_staging
from scripts.validate_data import validate_data
from scripts.load_error_data import load_error_data
from scripts.load_valid_data import load_valid_data

with DAG(
    dag_id="excel_to_postgres",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["excel", "postgres"]
) as dag:

    read_excel_task = PythonOperator(
        task_id="read_excel",
        python_callable=read_excel
    )

    load_staging_task = PythonOperator(
        task_id="load_staging",
        python_callable=load_staging
    )

    validate_task = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data
    )

    load_error_task = PythonOperator(
        task_id="load_error_data",
        python_callable=load_error_data
    )

    load_valid_task = PythonOperator(
        task_id="load_valid_data",
        python_callable=load_valid_data
    )

    # Flow: extract -> stage -> validate -> log errors first -> then strict check
    # This ensures error_log is populated BEFORE the DAG fails
    read_excel_task >> load_staging_task >> validate_task >> load_error_task >> load_valid_task
