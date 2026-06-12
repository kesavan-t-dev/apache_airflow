def deduplicate_one(payload):
    """Step 8: Deduplication within a single file's batch.

    Same EmployeeID + ExpenseDate + ExpenseAmount + VendorName = duplicate.
    First occurrence wins (status=PASS), the rest are SKIPPED.
    Records that already failed earlier validation become REJECTED.
    """
    file_name = payload.get("file_name", "?")
    valid_records = payload.get("valid", [])
    invalid_records = payload.get("invalid", [])

    seen = {}
    approved = []
    skipped = []
    rejected = list(invalid_records)

    for rec in valid_records:
        key = (
            rec.get("employee_id"),
            rec.get("expense_date"),
            rec.get("expense_amount"),
            rec.get("vendor_name"),
        )
        if key in seen:
            rec["status"] = "SKIPPED"
            rec["validation_errors"] = ["Duplicate expense in same upload batch"]
            skipped.append(rec)
        else:
            seen[key] = True
            rec["status"] = "PASS"
            approved.append(rec)

    print(
        f"[{file_name}] dedup: {len(approved)} approved, "
        f"{len(skipped)} skipped, {len(rejected)} rejected"
    )

    payload["approved"] = approved
    payload["rejected"] = rejected
    payload["skipped"] = skipped
    # `valid` and `invalid` are no longer needed after split
    payload.pop("valid", None)
    payload.pop("invalid", None)
    return payload
