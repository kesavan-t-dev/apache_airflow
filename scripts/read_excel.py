import pandas as pd
import os


# Expected columns in the Excel file
REQUIRED_COLUMNS = [
    'CoverMonth', 'SchemeCode', 'FirstName', 'Surname', 'Gender',
    'DoB', 'IDNo', 'AnnualIncome', 'MonthlyIncome', 'CellPhoneNumber',
    'PersonalEmailAddress'
]


def _str(value):
    """Plain string, or None for blanks. Ints stored as floats lose the .0."""
    if pd.isna(value):
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _num(value):
    """Numeric value, or None for blanks."""
    if pd.isna(value):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _date(value):
    """ISO date string (YYYY-MM-DD), or None. JSON-safe for XCom."""
    if pd.isna(value):
        return None
    try:
        return pd.to_datetime(value).date().isoformat()
    except (TypeError, ValueError):
        return None


def _validate_file(file_path):
    """
    File-Level Validation (Level 12):
    1. File exists
    2. File is not empty
    3. Required columns exist
    Returns error message or None if valid.
    """
    # 1. Check file exists
    if not os.path.exists(file_path):
        return f"File not found: {file_path}"

    # 2. Check file size (not empty)
    if os.path.getsize(file_path) == 0:
        return "File is empty (0 bytes)"

    return None


def _validate_dataframe(df):
    """
    Validate the DataFrame structure.
    Returns error message or None if valid.
    """
    # 1. Check if DataFrame has rows
    if len(df) == 0:
        return "File has no data rows (empty after header)"

    # 2. Check required columns exist
    missing_columns = []
    for col in REQUIRED_COLUMNS:
        if col not in df.columns:
            missing_columns.append(col)

    if missing_columns:
        return f"Missing required columns: {', '.join(missing_columns)}"

    return None


def read_excel(**context):

    file_path = "/opt/airflow/data/BulkTestChelseaData-Copy.xlsx"

    # FILE-LEVEL VALIDATION
    file_error = _validate_file(file_path)
    if file_error:
        raise ValueError(f"FILE VALIDATION FAILED: {file_error}")

    df = pd.read_excel(file_path)

    # DATAFRAME VALIDATION
    df_error = _validate_dataframe(df)
    if df_error:
        raise ValueError(f"FILE VALIDATION FAILED: {df_error}")

    records = []
    for _, row in df.iterrows():
        records.append({
            "cover_month": _date(row.get("CoverMonth")),
            "scheme_code": _str(row.get("SchemeCode")),
            "first_name": _str(row.get("FirstName")),
            "surname": _str(row.get("Surname")),
            "gender": _str(row.get("Gender")),
            "dob": _date(row.get("DoB")),
            "id_no": _str(row.get("IDNo")),
            "annual_income": _num(row.get("AnnualIncome")),
            "monthly_income": _num(row.get("MonthlyIncome")),
            "cell_phone": _str(row.get("CellPhoneNumber")),
            "email": _str(row.get("PersonalEmailAddress")),
        })

    context['ti'].xcom_push(
        key="excel_data",
        value=records
    )

    print(f"Excel file loaded: {len(records)} rows")
