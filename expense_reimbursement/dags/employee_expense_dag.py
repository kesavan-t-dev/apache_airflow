"""Employee Expense Reimbursement DAG (dynamic task mapping, flat layout).

Pipeline shape (every node below is a MAPPED task - one instance per file):

    discover_files                      <- runs once, returns list[file_path]
          |
          v
    read_one  [N]
          |
          v
    validate_file  [N]
          |
          v
    validate_schema  [N]
          |
          v
    validate_business_rules  [N]
          |
          v
    validate_lookup_approval  [N]
          |
          v
    deduplicate  [N]
          |
          v
    load_approved  [N]
          |
          v
    load_rejected  [N]   (chained on load_approved so each file's loads
          |               are kept on the same map_index; trigger_rule
          v               "all_done" means it still runs if load_approved
    audit  [N]            partially fails)
          |
          v
    reconcile  [N]

`N` is the number of .xlsx files dropped into /opt/airflow/data. The whole
pipeline is generated from `discover_files()` at runtime, so adding a new
file is drop-in: no DAG code changes needed.

Why a flat chain instead of a TaskGroup:
- The graph view shows all 10 stages explicitly (one node per stage).
- Per-file isolation is preserved automatically because each step takes
  `payload=<previous step>` -> Airflow wires per-index dependencies via
  the data flow, so file A never blocks file B.

Each mapped task carries a `payload` dict end-to-end through XCom.
Payload shape grows as the pipeline runs:
    file_name, file_path, batch_id, source_count, source_amount_sum,
    valid, invalid -> approved, rejected, skipped
"""
from airflow import DAG
from airflow.sdk import task
from datetime import datetime

from scripts.read_expense_excel import (
    discover_expense_files,
    read_one_expense_file,
)
from scripts.validate_file import validate_file_one
from scripts.validate_schema import validate_schema_one
from scripts.validate_business_rules import validate_business_rules_one
from scripts.validate_lookup_approval import validate_lookup_approval_one
from scripts.deduplicate import deduplicate_one
from scripts.load_approved import load_approved_one
from scripts.load_rejected import load_rejected_one
from scripts.audit import audit_one
from scripts.reconcile import reconcile_one


with DAG(
    dag_id="employee_expense_reimbursement",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["expense", "reimbursement", "validation", "dynamic"],
    max_active_tasks=16,
) as dag:

    @task
    def discover_files():
        return discover_expense_files()

    @task
    def read_one(file_path: str) -> dict:
        return read_one_expense_file(file_path)

    @task
    def validate_file(payload: dict) -> dict:
        return validate_file_one(payload)

    @task
    def validate_schema(payload: dict) -> dict:
        return validate_schema_one(payload)

    @task
    def validate_business_rules(payload: dict) -> dict:
        return validate_business_rules_one(payload)

    @task
    def validate_lookup_approval(payload: dict) -> dict:
        return validate_lookup_approval_one(payload)

    @task
    def deduplicate(payload: dict) -> dict:
        return deduplicate_one(payload)

    @task
    def load_approved(payload: dict) -> dict:
        return load_approved_one(payload)

    @task
    def load_rejected(payload: dict) -> dict:
        return load_rejected_one(payload)

    @task
    def audit(payload: dict) -> dict:
        return audit_one(payload)

    @task
    def reconcile(payload: dict) -> None:
        reconcile_one(payload)

    files = discover_files()
    r = read_one.expand(file_path=files)
    f = validate_file.expand(payload=r)
    s = validate_schema.expand(payload=f)
    b = validate_business_rules.expand(payload=s)
    lk = validate_lookup_approval.expand(payload=b)
    d = deduplicate.expand(payload=lk)
    a = load_approved.expand(payload=d)
    rej = load_rejected.expand(payload=a)
    au = audit.expand(payload=rej)
    reconcile.expand(payload=au)
