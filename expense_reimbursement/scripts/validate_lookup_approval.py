from airflow.providers.postgres.hooks.postgres import PostgresHook

def validate_lookup_approval(**context):
    """Steps 5,6,7: Lookup (Department from department_master), Approval, Receipt validation.

    This now performs a REAL master data lookup against the expense.department_master table
    instead of a hardcoded Python set.
    """
    records = context['ti'].xcom_pull(task_ids='validate_business_rules', key='business_valid') or []
    previous_invalid = context['ti'].xcom_pull(task_ids='validate_business_rules', key='business_invalid') or []

    # Load valid departments from the master table (real lookup)
    hook = PostgresHook(postgres_conn_id="postgres_db")
    valid_departments = set(
        row[0] for row in hook.get_records("SELECT department FROM expense.department_master")
    )

    if not valid_departments:
        print("WARNING: expense.department_master is empty! All department lookups will fail.")

    valid = []
    invalid = list(previous_invalid)

    for rec in records:
        errors = []
        dept = rec.get("department")
        amount = rec.get("expense_amount") or 0
        receipt = (rec.get("receipt_available") or "").strip().lower()
        approval_req = (rec.get("approval_required") or "").strip().lower()

        # Real master data lookup validation
        if dept not in valid_departments:
            errors.append(f"Invalid Department: {dept} (not found in department_master)")

        # Approval validation: > 3000 must have ApprovalRequired = Yes
        if amount > 3000 and approval_req != "yes":
            errors.append("Expense > 3000 requires ApprovalRequired = Yes")

        # Receipt validation: > 500 must have ReceiptAvailable = Yes
        if amount > 500 and receipt != "yes":
            errors.append("Expense > 500 requires ReceiptAvailable = Yes")

        if errors:
            rec["validation_errors"] = errors
            invalid.append(rec)
        else:
            valid.append(rec)

    print(f"Lookup + Approval + Receipt: {len(valid)} valid, {len(invalid)} invalid (cumulative)")
    context['ti'].xcom_push(key="lookup_valid", value=valid)
    context['ti'].xcom_push(key="lookup_invalid", value=invalid)
