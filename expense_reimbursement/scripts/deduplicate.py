def deduplicate(**context):
    """Step 8: Deduplication within the batch.
    Same EmployeeID + ExpenseDate + ExpenseAmount + VendorName = duplicate.
    First occurrence = PASS (if other validations passed), subsequent = SKIPPED.
    """
    valid_records = context['ti'].xcom_pull(task_ids='validate_lookup_approval', key='lookup_valid') or []
    invalid_records = context['ti'].xcom_pull(task_ids='validate_lookup_approval', key='lookup_invalid') or []

    seen = {}
    approved = []       # PASS or WARNING
    skipped = []
    rejected = list(invalid_records)  # already failed validations

    for rec in valid_records:
        key = (
            rec.get("employee_id"),
            rec.get("expense_date"),
            rec.get("expense_amount"),
            rec.get("vendor_name")
        )

        if key in seen:
            rec["status"] = "SKIPPED"
            rec["validation_errors"] = ["Duplicate expense in same upload batch"]
            skipped.append(rec)
        else:
            seen[key] = True
            rec["status"] = "PASS"
            approved.append(rec)

    print(f"Deduplication complete: {len(approved)} approved, {len(skipped)} skipped, {len(rejected)} rejected")

    context['ti'].xcom_push(key="approved_records", value=approved)
    context['ti'].xcom_push(key="skipped_records", value=skipped)
    context['ti'].xcom_push(key="rejected_records", value=rejected)
