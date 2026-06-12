# Employee Expense Reimbursement Pipeline

A realistic, production-style Airflow ETL pipeline that demonstrates:

- Multi-step row-level validation
- PASS / FAIL / SKIPPED / WARNING statuses
- Business rules and approval logic
- Lookup (master data) validation
- Deduplication
- Branching / Conditional execution
- Full audit trail

## Pipeline Flow

```
read_expense_excel
      ↓
validate_file
      ↓
validate_schema
      ↓
validate_business_rules
      ↓
validate_lookup_approval
      ↓
deduplicate
      ↓
branch_on_approved
     /               \
load_approved     load_rejected
     \               /
           audit
```

## Key Concepts Demonstrated

| Concept                    | How it's shown in this pipeline                     |
|---------------------------|-----------------------------------------------------|
| Multi-step validation     | Separate tasks for file, schema, business, lookup+approval |
| Row-level status          | PASS, FAIL, SKIPPED, WARNING                        |
| Deduplication             | Same (Employee + Date + Amount + Vendor) = SKIPPED  |
| Business rules            | Per-expense-type limits (Travel ≤ 5000, etc.)       |
| Approval logic            | Expense > 3000 requires ApprovalRequired = Yes      |
| Receipt validation        | Expense > 500 requires ReceiptAvailable = Yes       |
| Lookup validation         | Department must be in approved list                 |
| Branching                 | `BranchPythonOperator` decides load path            |
| Conditional execution     | Skipped records are not loaded to main table        |
| Error reporting           | Full record + error message in `employee_expense_reject` and audit |
| Data quality audit        | Every row written to `expense_validation_audit`     |

## Database Tables (all live under the `expense` schema)

All tables for this pipeline are created inside a dedicated Postgres schema called `expense`.
This keeps them cleanly separated from tables of your other projects (e.g. `members`, `stg_members`, `member_error_log`).

- `expense.stg_employee_expense` – Raw staging
- `expense.employee_expense` – Approved records (PASS + WARNING)
- `expense.employee_expense_reject` – Failed and skipped records
- `expense.expense_validation_audit` – Complete history with status per validation step
- `expense.department_master` – Master data for departments (seeded with IT, HR, Finance, Operations, Sales, Marketing)

The validation step `validate_lookup_approval` now performs a **real database lookup** against `expense.department_master` instead of a hardcoded list.

## Quick Start

1. Start the project
   ```bash
   cd expense_reimbursement
   docker-compose up -d
   ```

2. (Optional) Generate sample data (run locally)
   ```bash
   python scripts/generate_sample_data.py
   ```
   Copy the generated `EmployeeExpenseClaims.xlsx` into the `data/` folder (it will be mounted into the container).

3. Create tables in your target Postgres
   ```bash
   docker exec airflow_expense python /opt/airflow/scripts/create_tables.py
   ```

4. Access Airflow UI
   - http://localhost:8082
   - user: admin / password: admin

5. Trigger the DAG
   ```bash
   docker exec airflow_expense airflow dags trigger employee_expense_reimbursement
   ```

## Status Meanings

| Status   | Meaning                                      |
|----------|----------------------------------------------|
| PASS     | Record passed all validations                |
| FAIL     | Record failed one or more validations        |
| SKIPPED  | Duplicate within the same upload batch       |
| WARNING  | Suspicious (weekend, high volume) but loaded |

## Notes

- This project uses its own Airflow instance on port **8082** (to avoid conflict with the member-upload project).
- It connects to your **local Postgres** (host.docker.internal) for the expense data using the connection `postgres_db`.
- The internal metadata database runs on port 5433.

## Next Steps / Ideas to Extend

- Add a "Fraud Detection" task that produces WARNING status
- Add weekend/future date checks that produce WARNING or FAIL
- Add a quality score task that computes a batch-level data quality percentage
- Send email/Slack notification on high rejection rate using Branch + EmailOperator
- Implement SLA / timeout on the entire validation chain

This pipeline is much closer to real-world expense, claims, or transaction processing systems than simple "load everything" examples.
