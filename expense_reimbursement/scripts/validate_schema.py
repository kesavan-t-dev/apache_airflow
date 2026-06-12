def validate_schema_one(payload):
    """Step 2 + 3: Schema + basic data-type validation.

    Moves any record that fails a schema check from `valid` to `invalid`.
    """
    file_name = payload.get("file_name", "?")
    records = payload.get("valid", [])
    invalid = list(payload.get("invalid", []))

    valid = []
    for rec in records:
        errors = []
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

    print(f"[{file_name}] schema: {len(valid)} valid, {len(invalid)} invalid")
    payload["valid"] = valid
    payload["invalid"] = invalid
    return payload
