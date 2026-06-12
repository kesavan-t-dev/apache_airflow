from airflow.providers.postgres.hooks.postgres import PostgresHook

def audit(**context):
    """Write every record's final status to expense_validation_audit for full traceability."""
    approved = context['ti'].xcom_pull(task_ids='deduplicate', key='approved_records') or []
    rejected = context['ti'].xcom_pull(task_ids='deduplicate', key='rejected_records') or []
    skipped  = context['ti'].xcom_pull(task_ids='deduplicate', key='skipped_records' ) or []

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cur = conn.cursor()

    batch_id = approved[0]["upload_batch_id"] if approved else (rejected[0]["upload_batch_id"] if rejected else None)

    total = 0
    for rec in approved:
        err = ", ".join(rec.get("validation_errors", [])) or None
        cur.execute("""
            INSERT INTO expense.expense_validation_audit
            (row_no, upload_batch_id, employee_id, expense_id, expense_date,
             expense_type, expense_amount, vendor_name, status, validation_step, error_message)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            rec.get("_raw_row_no"), batch_id, rec["employee_id"], rec["expense_id"], rec["expense_date"],
            rec["expense_type"], rec["expense_amount"], rec["vendor_name"],
            rec.get("status", "PASS"), "final", err
        ))
        total += 1

    for rec in rejected + skipped:
        err = ", ".join(rec.get("validation_errors", [])) or "Failed validation"
        status = rec.get("status", "FAIL")
        cur.execute("""
            INSERT INTO expense.expense_validation_audit
            (row_no, upload_batch_id, employee_id, expense_id, expense_date,
             expense_type, expense_amount, vendor_name, status, validation_step, error_message)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            rec.get("_raw_row_no"), batch_id, rec["employee_id"], rec["expense_id"], rec["expense_date"],
            rec["expense_type"], rec["expense_amount"], rec["vendor_name"],
            status, "final", err
        ))
        total += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"Audit written for {total} records (batch {batch_id})")
