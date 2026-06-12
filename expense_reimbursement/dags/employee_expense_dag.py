from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime

from scripts.read_expense_excel import read_expense_excel
from scripts.validate_file import validate_file
from scripts.validate_schema import validate_schema
from scripts.validate_business_rules import validate_business_rules
from scripts.validate_lookup_approval import validate_lookup_approval
from scripts.deduplicate import deduplicate
from scripts.load_approved import load_approved
from scripts.load_rejected import load_rejected
from scripts.audit import audit
from scripts.reconcile import reconcile


with DAG(
    dag_id="employee_expense_reimbursement",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["expense", "reimbursement", "validation"],
) as dag:

    read_task = PythonOperator(
        task_id="read_expense_excel",
        python_callable=read_expense_excel,
    )

    file_task = PythonOperator(
        task_id="validate_file",
        python_callable=validate_file,
    )

    schema_task = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_schema,
    )

    business_task = PythonOperator(
        task_id="validate_business_rules",
        python_callable=validate_business_rules,
    )

    lookup_task = PythonOperator(
        task_id="validate_lookup_approval",
        python_callable=validate_lookup_approval,
    )

    dedup_task = PythonOperator(
        task_id="deduplicate",
        python_callable=deduplicate,
    )

    load_approved_task = PythonOperator(
        task_id="load_approved",
        python_callable=load_approved,
    )

    load_rejected_task = PythonOperator(
        task_id="load_rejected",
        python_callable=load_rejected,
    )

    audit_task = PythonOperator(
        task_id="audit",
        python_callable=audit,
        trigger_rule="all_done",
    )

    reconcile_task = PythonOperator(
        task_id="reconcile",
        python_callable=reconcile,
    )

    read_task >> file_task >> schema_task >> business_task >> lookup_task >> dedup_task

    dedup_task >> [load_approved_task, load_rejected_task] >> audit_task >> reconcile_task
