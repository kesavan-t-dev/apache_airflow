def validate_file_one(payload):
    """Step 1: Per-file validation passthrough.

    File existence, size, and required-column checks already happen inside
    read_one_expense_file. This task is kept as a separate step so each
    stage of the pipeline is visible in the Airflow UI.
    """
    file_name = payload.get("file_name", "?")
    valid_count = len(payload.get("valid", []))
    print(f"[{file_name}] file validation passed, {valid_count} records proceeding")
    return payload
