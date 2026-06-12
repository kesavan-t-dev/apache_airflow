from airflow.providers.postgres.hooks.postgres import PostgresHook


def load_approved_one(payload):
    """Load PASS / WARNING records into expense.employee_expense (UPSERT)."""
    file_name = payload.get("file_name", "?")
    approved = payload.get("approved", [])
    if not approved:
        print(f"[{file_name}] no approved records to load")
        return payload

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cur = conn.cursor()

    loaded = 0
    for rec in approved:
        cur.execute("""
            INSERT INTO expense.employee_expense
            (employee_id, employee_name, department, manager_id, joining_date,
             expense_id, expense_date, expense_type, expense_amount, currency,
             vendor_name, receipt_available, approval_required, project_code,
             cost_center, upload_batch_id, status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (employee_id, expense_id, upload_batch_id) DO UPDATE SET
                employee_name = EXCLUDED.employee_name,
                department = EXCLUDED.department,
                manager_id = EXCLUDED.manager_id,
                joining_date = EXCLUDED.joining_date,
                expense_date = EXCLUDED.expense_date,
                expense_type = EXCLUDED.expense_type,
                expense_amount = EXCLUDED.expense_amount,
                currency = EXCLUDED.currency,
                vendor_name = EXCLUDED.vendor_name,
                receipt_available = EXCLUDED.receipt_available,
                approval_required = EXCLUDED.approval_required,
                project_code = EXCLUDED.project_code,
                cost_center = EXCLUDED.cost_center,
                status = EXCLUDED.status,
                created_at = NOW()
        """, (
            rec["employee_id"], rec["employee_name"], rec["department"],
            rec["manager_id"], rec["joining_date"],
            rec["expense_id"], rec["expense_date"], rec["expense_type"],
            rec["expense_amount"], rec["currency"],
            rec["vendor_name"], rec["receipt_available"], rec["approval_required"],
            rec["project_code"], rec["cost_center"],
            rec["upload_batch_id"], rec.get("status", "PASS"),
        ))
        loaded += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"[{file_name}] loaded {loaded} approved records into employee_expense")
    return payload
