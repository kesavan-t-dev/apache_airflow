from airflow.providers.postgres.hooks.postgres import PostgresHook


def load_rejected_one(payload):
    """Load FAIL + SKIPPED records into expense.employee_expense_reject."""
    file_name = payload.get("file_name", "?")
    rejected = payload.get("rejected", [])
    skipped = payload.get("skipped", [])
    all_bad = rejected + skipped
    if not all_bad:
        print(f"[{file_name}] no rejected/skipped records to load")
        return payload

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cur = conn.cursor()

    loaded = 0
    for rec in all_bad:
        err = ", ".join(rec.get("validation_errors", [])) or "Failed validation"
        cur.execute(
            """
            INSERT INTO expense.employee_expense_reject
            (employee_id, employee_name, department, manager_id, joining_date,
             expense_id, expense_date, expense_type, expense_amount, currency,
             vendor_name, receipt_available, approval_required, project_code,
             cost_center, upload_batch_id, error_message)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (employee_id, expense_id, upload_batch_id) DO NOTHING
            """,
            (
                rec.get("employee_id"), rec.get("employee_name"), rec.get("department"),
                rec.get("manager_id"), rec.get("joining_date"),
                rec.get("expense_id"), rec.get("expense_date"), rec.get("expense_type"),
                rec.get("expense_amount"), rec.get("currency"),
                rec.get("vendor_name"), rec.get("receipt_available"),
                rec.get("approval_required"), rec.get("project_code"),
                rec.get("cost_center"), rec.get("upload_batch_id"), err,
            ),
        )
        loaded += 1

    conn.commit()
    cur.close()
    conn.close()
    print(
        f"[{file_name}] loaded {loaded} rejected/skipped records "
        f"into employee_expense_reject"
    )
    return payload
