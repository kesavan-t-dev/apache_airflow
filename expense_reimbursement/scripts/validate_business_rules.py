LIMITS = {
    "Travel": 5000,
    "Food": 1000,
    "Hotel": 10000,
    "Fuel": 3000,
    "Medical": 15000,
    "Internet": 2000,
    "Training": 8000,
}


def validate_business_rules_one(payload):
    """Step 4: Business validation - per-expense-type limits + positive amount."""
    file_name = payload.get("file_name", "?")
    records = payload.get("valid", [])
    invalid = list(payload.get("invalid", []))

    valid = []
    for rec in records:
        errors = []
        etype = rec.get("expense_type")
        amount = rec.get("expense_amount") or 0

        if amount <= 0:
            errors.append(
                f"Invalid expense_amount {amount}: must be greater than zero"
            )

        limit = LIMITS.get(etype)
        if limit is not None and amount > limit:
            errors.append(f"{etype} amount {amount} exceeds limit of {limit}")

        if errors:
            rec["validation_errors"] = errors
            invalid.append(rec)
        else:
            valid.append(rec)

    print(
        f"[{file_name}] business: {len(valid)} valid, "
        f"{len(invalid)} invalid (cumulative)"
    )
    payload["valid"] = valid
    payload["invalid"] = invalid
    return payload
