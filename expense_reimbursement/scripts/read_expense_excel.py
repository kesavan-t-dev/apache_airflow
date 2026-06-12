import pandas as pd
import os
from datetime import datetime

REQUIRED_COLUMNS = [
    'EmployeeID', 'EmployeeName', 'Department', 'ManagerID', 'JoiningDate',
    'ExpenseID', 'ExpenseDate', 'ExpenseType', 'ExpenseAmount', 'Currency',
    'VendorName', 'ReceiptAvailable', 'ApprovalRequired', 'ProjectCode', 'CostCenter'
]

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

def read_expense_excel(**context):
    file_path = "/opt/airflow/data/EmployeeExpenseClaims.xlsx"

    if not os.path.exists(file_path):
        raise ValueError(f"FILE VALIDATION FAILED: File not found - {file_path}")

    if os.path.getsize(file_path) == 0:
        raise ValueError("FILE VALIDATION FAILED: File is empty (0 bytes)")

    df = pd.read_excel(file_path)

    if len(df) == 0:
        raise ValueError("FILE VALIDATION FAILED: No data rows found")

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"FILE VALIDATION FAILED: Missing columns: {', '.join(missing)}")

    batch_id = int(datetime.now().timestamp())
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
            "_raw_row_no": idx + 2   # Excel row number (1-indexed + header)
        })

    source_count = len(records)
    source_amount_sum = round(
        sum((r["expense_amount"] or 0) for r in records), 2
    )

    print(f"Successfully read {source_count} expense records from Excel "
          f"(batch={batch_id}, sum={source_amount_sum})")

    context['ti'].xcom_push(key="expense_data", value=records)
    context['ti'].xcom_push(key="batch_id", value=batch_id)
    context['ti'].xcom_push(key="source_count", value=source_count)
    context['ti'].xcom_push(key="source_amount_sum", value=source_amount_sum)
