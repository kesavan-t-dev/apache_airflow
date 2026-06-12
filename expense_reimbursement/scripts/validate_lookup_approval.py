from airflow.providers.postgres.hooks.postgres import PostgresHook


def validate_lookup_approval_one(payload):
    """Steps 5, 6, 7: Department lookup + approval + receipt validation.

    Performs a real master-data lookup against expense.department_master
    instead of a hardcoded Python set.
    """
    file_name = payload.get("file_name", "?")
    records = payload.get("valid", [])
    invalid = list(payload.get("invalid", []))

    hook = PostgresHook(postgres_conn_id="postgres_db")
    valid_departments = set(
        row[0]
        for row in hook.get_records(
            "SELECT department FROM expense.department_master"
        )
    )
    if not valid_departments:
        print(f"[{file_name}] WARNING: department_master is empty; all dept lookups will fail")

    valid = []
    for rec in records:
        errors = []
        dept = rec.get("department")
        amount = rec.get("expense_amount") or 0
        receipt = (rec.get("receipt_available") or "").strip().lower()
        approval_req = (rec.get("approval_required") or "").strip().lower()

        if dept not in valid_departments:
            errors.append(
                f"Invalid Department: {dept} (not found in department_master)"
            )
        if amount > 3000 and approval_req != "yes":
            errors.append("Expense > 3000 requires ApprovalRequired = Yes")
        if amount > 500 and receipt != "yes":
            errors.append("Expense > 500 requires ReceiptAvailable = Yes")

        if errors:
            rec["validation_errors"] = errors
            invalid.append(rec)
        else:
            valid.append(rec)

    print(
        f"[{file_name}] lookup+approval+receipt: {len(valid)} valid, "
        f"{len(invalid)} invalid (cumulative)"
    )
    payload["valid"] = valid
    payload["invalid"] = invalid
    return payload
