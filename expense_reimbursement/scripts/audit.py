from airflow.providers.postgres.hooks.postgres import PostgresHook


def audit_one(payload):
    """Write every record's final status to expense.expense_validation_audit.

    This is an append-only history log: for every batch and every row we
    record PASS / FAIL / SKIPPED + error_message so that the full lifecycle
    of a row is reconstructable later.
    """
    file_name = payload.get("file_name", "?")
    approved = payload.get("approved", []) or []
    rejected = payload.get("rejected", []) or []
    skipped = payload.get("skipped", []) or []
    batch_id = payload.get("batch_id")

    if batch_id is None and (approved or rejected):
        batch_id = (approved[0]["upload_batch_id"]
                    if approved else rejected[0]["upload_batch_id"])

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cur = conn.cursor()

    total = 0
    for rec in approved:
        err = ", ".join(rec.get("validation_errors", [])) or None
        cur.execute("""
            INSERT INTO expense.expense_validation_audit
            (row_no, upload_batch_id, employee_id, expense_id, expense_date,
             expense_type, expense_amount, vendor_name, status, validation_step, error_message)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            rec.get("_raw_row_no"), batch_id, rec["employee_id"], rec["expense_id"],
            rec["expense_date"], rec["expense_type"], rec["expense_amount"],
            rec["vendor_name"], rec.get("status", "PASS"), "final", err,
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
            rec.get("_raw_row_no"), batch_id, rec["employee_id"], rec["expense_id"],
            rec["expense_date"], rec["expense_type"], rec["expense_amount"],
            rec["vendor_name"], status, "final", err,
        ))
        total += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"[{file_name}] audit written for {total} records (batch {batch_id})")
    return payload
