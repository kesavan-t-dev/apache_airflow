import re

EMAIL_PATTERN = r'^[^@\s]+@[^@\s]+\.[^@\s]+$'
VALID_GENDERS = ['male', 'female', 'm', 'f']


def _clean(row):
    """Trim strings and normalize email."""
    for key, value in list(row.items()):
        if isinstance(value, str):
            row[key] = value.strip()
    if row.get("email"):
        row["email"] = str(row["email"]).strip().lower()
    return row


def _validate(row):
    """Return error string if invalid, else empty string."""
    errors = []

    # 1. Name: Either first_name OR surname must exist
    if not row.get("first_name") and not row.get("surname"):
        errors.append("Name Missing")

    # 2. ID Number: Required
    if not row.get("id_no"):
        errors.append("ID Missing")

    # 3. Email: Required and must be valid format
    email = row.get("email")
    if not email:
        errors.append("Email Missing")
    elif not re.match(EMAIL_PATTERN, str(email)):
        errors.append("Invalid Email")

    # 4. Cell Phone: Required
    if not row.get("cell_phone"):
        errors.append("Cell Phone Missing")

    # 5. Gender: Must be valid (Male/Female/M/F)
    gender = row.get("gender")
    if not gender:
        errors.append("Gender Missing")
    elif str(gender).lower() not in VALID_GENDERS:
        errors.append("Invalid Gender")

    # 6. Date of Birth: Required
    if not row.get("dob"):
        errors.append("DOB Missing")

    # 7. Cover Month: Required
    if not row.get("cover_month"):
        errors.append("Cover Month Missing")

    # 8. Annual Income: Must be positive number
    annual = row.get("annual_income")
    if annual is None:
        errors.append("Annual Income Missing")
    elif not isinstance(annual, (int, float)) or annual < 0:
        errors.append("Invalid Annual Income")

    # 9. Monthly Income: Must be positive number
    monthly = row.get("monthly_income")
    if monthly is None:
        errors.append("Monthly Income Missing")
    elif not isinstance(monthly, (int, float)) or monthly < 0:
        errors.append("Invalid Monthly Income")

    return ", ".join(errors)


def _find_duplicates_in_excel(records):
    """
    Deduplication within Excel (Level 3):
    Find rows with duplicate id_no within the same file.
    Returns dict: {id_no: [list of row numbers]}
    """
    id_occurrences = {}
    for index, row in enumerate(records, start=1):
        id_no = row.get("id_no")
        if id_no:
            if id_no not in id_occurrences:
                id_occurrences[id_no] = []
            id_occurrences[id_no].append(index)

    # Return only duplicates (more than 1 occurrence)
    duplicates = {k: v for k, v in id_occurrences.items() if len(v) > 1}
    return duplicates


def validate_data(**context):
    """
    Validate all rows from staging. Push two lists to XCom:
      - valid_records: rows that passed all checks
      - invalid_records: FULL row data + row_no + error_message (for draft correction)

    Includes:
      - Field validations (mandatory, format, range)
      - Deduplication within Excel (same id_no twice in file)
    """
    records = context['ti'].xcom_pull(task_ids='read_excel', key='excel_data')

    # DEDUPLICATION CHECK - find duplicate IDs within Excel
    duplicates = _find_duplicates_in_excel(records)
    duplicate_rows = set()
    if duplicates:
        print(f"Found {len(duplicates)} duplicate ID(s) within Excel file:")
        for id_no, rows in duplicates.items():
            print(f"  ID {id_no} appears in rows: {rows}")
            # Mark all but the first occurrence as duplicates
            for row_num in rows[1:]:
                duplicate_rows.add(row_num)

    valid_records = []
    invalid_records = []

    for index, row in enumerate(records, start=1):
        row = _clean(row)
        errors = []

        # Check if this row is a duplicate (not the first occurrence)
        if index in duplicate_rows:
            errors.append(f"Duplicate ID in Excel (first at row {duplicates[row.get('id_no')][0]})")

        # Run standard field validations
        field_errors = _validate(row)
        if field_errors:
            errors.append(field_errors)

        if errors:
            # Store FULL record data so it can be reviewed/corrected
            invalid_records.append({
                "row_no": index,
                "error_message": ", ".join(errors),
                # Full draft fields
                "cover_month": row.get("cover_month"),
                "scheme_code": row.get("scheme_code"),
                "first_name": row.get("first_name"),
                "surname": row.get("surname"),
                "gender": row.get("gender"),
                "dob": row.get("dob"),
                "id_no": row.get("id_no"),
                "annual_income": row.get("annual_income"),
                "monthly_income": row.get("monthly_income"),
                "cell_phone": row.get("cell_phone"),
                "email": row.get("email"),
            })
        else:
            valid_records.append(row)

    print(f"Validation complete: {len(valid_records)} valid, {len(invalid_records)} invalid")
    if duplicate_rows:
        print(f"  - {len(duplicate_rows)} duplicate row(s) rejected")

    context['ti'].xcom_push(key='valid_records', value=valid_records)
    context['ti'].xcom_push(key='invalid_records', value=invalid_records)
