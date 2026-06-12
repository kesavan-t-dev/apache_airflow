def validate_schema(**context):
    """Step 2 + 3: Schema + Basic Data Type validation (simplified for demo)."""
    records = context['ti'].xcom_pull(task_ids='validate_file', key='validated_records')

    valid = []
    invalid = []

    for rec in records:
        errors = []
        # Basic required field checks (schema level)
        if not rec.get("employee_id"):
            errors.append("Missing EmployeeID")
        if not rec.get("expense_id"):
            errors.append("Missing ExpenseID")
        if rec.get("expense_amount") is None:
            errors.append("Missing or invalid ExpenseAmount")

        if errors:
            rec["validation_errors"] = errors
            invalid.append(rec)
        else:
            valid.append(rec)

    print(f"Schema validation: {len(valid)} valid, {len(invalid)} invalid")
    context['ti'].xcom_push(key="schema_valid", value=valid)
    context['ti'].xcom_push(key="schema_invalid", value=invalid)
