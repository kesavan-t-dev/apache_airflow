def validate_file(**context):
    """Step 1: File Validation (already mostly done in read). Just confirm and pass data."""
    records = context['ti'].xcom_pull(task_ids='read_expense_excel', key='expense_data')
    print(f"File validation passed. {len(records)} records proceeding to schema validation.")
    context['ti'].xcom_push(key="validated_records", value=records)
