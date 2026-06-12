"""File discovery + per-file Excel reader for the dynamic-mapped DAG.

- discover_expense_files() runs ONCE per DAG run and returns the list of
  Excel files the rest of the pipeline should fan out over.
- read_one_expense_file(file_path) runs ONCE per discovered file and
  returns a `payload` dict that flows through every downstream task.
"""
import pandas as pd
import os
from datetime import datetime

REQUIRED_COLUMNS = [
    'EmployeeID', 'EmployeeName', 'Department', 'ManagerID', 'JoiningDate',
    'ExpenseID', 'ExpenseDate', 'ExpenseType', 'ExpenseAmount', 'Currency',
    'VendorName', 'ReceiptAvailable', 'ApprovalRequired', 'ProjectCode', 'CostCenter'
]

DATA_FOLDER = "/opt/airflow/data"


def _str(val):
    if pd.isna(val):
        return None
    return str(val).strip()


def _date(val):
    if pd.isna(val):
        return None
    try:
        return pd.to_datetime(val).date().isoformat()
    except Exception:
        return None


def _num(val):
    if pd.isna(val):
        return None
    try:
        return float(val)
    except Exception:
        return None


def discover_expense_files():
    """Return sorted absolute paths of every .xlsx file in the data folder.

    Each returned path becomes one mapped instance of the per-file
    pipeline (read -> validate -> load -> audit -> reconcile).
    Backup files (created by clean_excel_data.py) are excluded.
    """
    if not os.path.isdir(DATA_FOLDER):
        raise ValueError(f"FILE DISCOVERY FAILED: Folder not found - {DATA_FOLDER}")

    files = sorted(
        os.path.join(DATA_FOLDER, f)
        for f in os.listdir(DATA_FOLDER)
        if f.lower().endswith(".xlsx")
        and not f.lower().endswith(".backup.xlsx")
    )
    if not files:
        raise ValueError(
            f"FILE DISCOVERY FAILED: No .xlsx files found in {DATA_FOLDER}"
        )

    print(f"Discovered {len(files)} expense file(s):")
    for f in files:
        print(f"  - {f}")
    return files


def read_one_expense_file(file_path):
    """Read a single Excel file and return the initial pipeline payload.

    Payload shape (this dict flows through every downstream task):
        file_name           : str
        file_path           : str
        batch_id            : int        (unique per file)
        source_count        : int        (rows read from Excel)
        source_amount_sum   : float      (sum of ExpenseAmount in Excel)
        valid               : list[dict] (records still passing validation)
        invalid             : list[dict] (records that have failed at least one check)

    Later tasks add `approved`, `rejected`, `skipped` to the payload.
    """
    if not os.path.exists(file_path):
        raise ValueError(f"FILE VALIDATION FAILED: File not found - {file_path}")
    if os.path.getsize(file_path) == 0:
        raise ValueError(f"FILE VALIDATION FAILED: File is empty (0 bytes) - {file_path}")

    df = pd.read_excel(file_path)
    if len(df) == 0:
        raise ValueError(f"FILE VALIDATION FAILED: No data rows - {file_path}")

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(
            f"FILE VALIDATION FAILED: {file_path} missing columns: {', '.join(missing)}"
        )

    file_name = os.path.basename(file_path)
    # Make batch_id unique per file so two files in the same DAG run never collide.
    batch_id = int(datetime.now().timestamp() * 1000) + (abs(hash(file_name)) & 0xFFFF)

    records = []
    for idx, row in df.iterrows():
        records.append({
            "employee_id": _str(row.get("EmployeeID")),
            "employee_name": _str(row.get("EmployeeName")),
            "department": _str(row.get("Department")),
            "manager_id": _str(row.get("ManagerID")),
            "joining_date": _date(row.get("JoiningDate")),
            "expense_id": _str(row.get("ExpenseID")),
            "expense_date": _date(row.get("ExpenseDate")),
            "expense_type": _str(row.get("ExpenseType")),
            "expense_amount": _num(row.get("ExpenseAmount")),
            "currency": _str(row.get("Currency")),
            "vendor_name": _str(row.get("VendorName")),
            "receipt_available": _str(row.get("ReceiptAvailable")),
            "approval_required": _str(row.get("ApprovalRequired")),
            "project_code": _str(row.get("ProjectCode")),
            "cost_center": _str(row.get("CostCenter")),
            "upload_batch_id": batch_id,
            "created_date": datetime.now().isoformat(),
            "_raw_row_no": idx + 2,
            "_source_file": file_name,
        })

    source_count = len(records)
    source_amount_sum = round(
        sum((r["expense_amount"] or 0) for r in records), 2
    )

    print(
        f"[{file_name}] read {source_count} records, "
        f"batch_id={batch_id}, sum={source_amount_sum}"
    )

    return {
        "file_name": file_name,
        "file_path": file_path,
        "batch_id": batch_id,
        "source_count": source_count,
        "source_amount_sum": source_amount_sum,
        "valid": records,
        "invalid": [],
    }
