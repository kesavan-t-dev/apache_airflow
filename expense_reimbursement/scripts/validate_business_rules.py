def validate_business_rules(**context):
    """Step 4: Business Validation - per expense type limits."""
    records = context['ti'].xcom_pull(task_ids='validate_schema', key='schema_valid') or []
    previous_invalid = context['ti'].xcom_pull(task_ids='validate_schema', key='schema_invalid') or []

    valid = []
    invalid = list(previous_invalid)  # carry forward previous failures

    limits = {
        "Travel": 5000,
        "Food": 1000,
        "Hotel": 10000,
        "Fuel": 3000,
        "Medical": 15000,
        "Internet": 2000,
        "Training": 8000
    }

    for rec in records:
        errors = []
        etype = rec.get("expense_type")
        amount = rec.get("expense_amount") or 0

        if amount <= 0:
            errors.append(f"Invalid expense_amount {amount}: must be greater than zero")

        limit = limits.get(etype)
        if limit is not None and amount > limit:
            errors.append(f"{etype} amount {amount} exceeds limit of {limit}")

        if errors:
            rec["validation_errors"] = errors
            invalid.append(rec)
        else:
            valid.append(rec)

    print(f"Business rules: {len(valid)} valid, {len(invalid)} invalid (cumulative)")
    context['ti'].xcom_push(key="business_valid", value=valid)
    context['ti'].xcom_push(key="business_invalid", value=invalid)
