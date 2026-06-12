"""
Run this script to (re)create the required tables in your target Postgres database.
It uses the 'postgres_db' Airflow connection.

This script uses a dedicated schema called "expense" so that all tables for
the Employee Expense Reimbursement pipeline are cleanly separated from
your other projects (e.g. the old members / stg_members tables).

WARNING: This script DROPS the "expense" schema (if it exists) for clean recreation.
Only use this in dev/demo environments.
"""
from airflow.providers.postgres.hooks.postgres import PostgresHook

hook = PostgresHook(postgres_conn_id="postgres_db")
conn = hook.get_conn()
cursor = conn.cursor()

print("Dropping existing 'expense' schema (if any) for clean recreation...")

cursor.execute("DROP SCHEMA IF EXISTS expense CASCADE;")

print("Creating schema 'expense' and tables for Employee Expense Reimbursement Pipeline...")

cursor.execute("CREATE SCHEMA expense;")

# 1. Staging table - raw upload (inside expense schema)
cursor.execute("""
CREATE TABLE expense.stg_employee_expense (
    id SERIAL PRIMARY KEY,
    employee_id VARCHAR(20),
    employee_name VARCHAR(100),
    department VARCHAR(50),
    manager_id VARCHAR(20),
    joining_date DATE,
    expense_id VARCHAR(20),
    expense_date DATE,
    expense_type VARCHAR(50),
    expense_amount NUMERIC(12,2),
    currency VARCHAR(10),
    vendor_name VARCHAR(100),
    receipt_available VARCHAR(10),
    approval_required VARCHAR(10),
    project_code VARCHAR(20),
    cost_center VARCHAR(20),
    upload_batch_id BIGINT,
    created_date TIMESTAMP,
    _raw_row_no INT
);
""")

# 2. Valid/Approved expenses
cursor.execute("""
CREATE TABLE expense.employee_expense (
    id SERIAL PRIMARY KEY,
    employee_id VARCHAR(20),
    employee_name VARCHAR(100),
    department VARCHAR(50),
    manager_id VARCHAR(20),
    joining_date DATE,
    expense_id VARCHAR(20),
    expense_date DATE,
    expense_type VARCHAR(50),
    expense_amount NUMERIC(12,2),
    currency VARCHAR(10),
    vendor_name VARCHAR(100),
    receipt_available VARCHAR(10),
    approval_required VARCHAR(10),
    project_code VARCHAR(20),
    cost_center VARCHAR(20),
    upload_batch_id BIGINT,
    status VARCHAR(20),           -- PASS or WARNING
    created_at TIMESTAMP DEFAULT NOW(),
    CONSTRAINT uq_employee_expense UNIQUE (employee_id, expense_id, upload_batch_id)
);
""")

# 3. Rejected expenses
cursor.execute("""
CREATE TABLE expense.employee_expense_reject (
    id SERIAL PRIMARY KEY,
    employee_id VARCHAR(20),
    employee_name VARCHAR(100),
    department VARCHAR(50),
    manager_id VARCHAR(20),
    joining_date DATE,
    expense_id VARCHAR(20),
    expense_date DATE,
    expense_type VARCHAR(50),
    expense_amount NUMERIC(12,2),
    currency VARCHAR(10),
    vendor_name VARCHAR(100),
    receipt_available VARCHAR(10),
    approval_required VARCHAR(10),
    project_code VARCHAR(20),
    cost_center VARCHAR(20),
    upload_batch_id BIGINT,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT NOW(),
    CONSTRAINT uq_employee_expense_reject UNIQUE (employee_id, expense_id, upload_batch_id)
);
""")

# 4. Validation Audit - every row's full history
cursor.execute("""
CREATE TABLE expense.expense_validation_audit (
    audit_id SERIAL PRIMARY KEY,
    row_no INT,
    upload_batch_id BIGINT,
    employee_id VARCHAR(20),
    expense_id VARCHAR(20),
    expense_date DATE,
    expense_type VARCHAR(50),
    expense_amount NUMERIC(12,2),
    vendor_name VARCHAR(100),
    status VARCHAR(20),           -- PASS, FAIL, SKIPPED, WARNING
    validation_step VARCHAR(100), -- Which step produced this result
    error_message TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);
""")

# 5. Department Master (real master data table for lookup validation)
cursor.execute("""
CREATE TABLE expense.department_master (
    department VARCHAR(50) PRIMARY KEY,
    description VARCHAR(200)
);
""")

# Seed the master data
cursor.execute("""
INSERT INTO expense.department_master (department, description) VALUES
    ('IT', 'Information Technology'),
    ('HR', 'Human Resources'),
    ('Finance', 'Finance & Accounting'),
    ('Operations', 'Operations'),
    ('Sales', 'Sales'),
    ('Marketing', 'Marketing')
ON CONFLICT (department) DO NOTHING;
""")

# 6. Reconciliation report - one row per (batch, file) proving source ↔ target balance.
# Now keyed on (upload_batch_id, file_name) because a single DAG run can
# fan out over many Excel files (dynamic task mapping), each getting its own batch.
cursor.execute("""
CREATE TABLE expense.reconciliation_report (
    id SERIAL PRIMARY KEY,
    upload_batch_id BIGINT,
    file_name VARCHAR(200),
    source_count INT,
    approved_count INT,
    rejected_count INT,
    skipped_count INT,
    db_employee_expense_count INT,
    db_employee_expense_reject_count INT,
    db_audit_count INT,
    source_amount_sum NUMERIC(16,2),
    pipeline_amount_sum NUMERIC(16,2),
    status VARCHAR(10),                -- PASS or FAIL
    mismatches TEXT,
    run_at TIMESTAMP DEFAULT NOW(),
    CONSTRAINT uq_reconciliation_batch_file UNIQUE (upload_batch_id, file_name)
);
""")

conn.commit()
print("Schema 'expense' and all tables (including department_master with seed data and reconciliation_report) created successfully!")

cursor.close()
conn.close()
