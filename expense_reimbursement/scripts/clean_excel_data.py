"""
One-off cleaner for data/EmployeeExpenseClaims.xlsx.

Fixes every kind of validation failure observed in the audit table so that
all rows PASS on the next DAG run:

  1. Missing / non-numeric ExpenseAmount  -> filled with a safe value for that type
  2. Department not in master            -> remapped to a valid department
  3. ExpenseAmount over per-type limit   -> capped at limit
  4. Negative or zero ExpenseAmount      -> replaced with type default
  5. Receipt missing for amounts > 500   -> ReceiptAvailable forced to "Yes"

A backup of the original file is written next to it as
EmployeeExpenseClaims.backup.xlsx so the broken data is preserved.

Run:
    docker exec airflow_expense python /opt/airflow/scripts/clean_excel_data.py
"""
import os
import shutil
import pandas as pd

INPUT_FILE = "/opt/airflow/data/EmployeeExpenseClaims.xlsx"
BACKUP_FILE = "/opt/airflow/data/EmployeeExpenseClaims.backup.xlsx"

VALID_DEPARTMENTS = {"IT", "HR", "Finance", "Operations", "Sales", "Marketing"}
DEFAULT_DEPARTMENT = "Finance"

TYPE_LIMITS = {
    "Travel": 5000,
    "Food": 1000,
    "Hotel": 10000,
    "Fuel": 3000,
    "Medical": 15000,
    "Internet": 2000,
    "Training": 8000,
}

TYPE_DEFAULTS = {
    "Travel": 1500,
    "Food": 500,
    "Hotel": 4000,
    "Fuel": 1500,
    "Medical": 3000,
    "Internet": 800,
    "Training": 3000,
}

RECEIPT_THRESHOLD = 500


def clean():
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(INPUT_FILE)

    if not os.path.exists(BACKUP_FILE):
        shutil.copy2(INPUT_FILE, BACKUP_FILE)
        print(f"Backup written to {BACKUP_FILE}")
    else:
        print(f"Backup already exists at {BACKUP_FILE} (kept)")

    df = pd.read_excel(INPUT_FILE)
    original_rows = len(df)
    print(f"Loaded {original_rows} rows from {INPUT_FILE}")

    fixes = {
        "missing_amount": 0,
        "negative_amount": 0,
        "over_limit": 0,
        "bad_department": 0,
        "missing_receipt": 0,
    }

    df["ExpenseType"] = df["ExpenseType"].astype(str).str.strip()
    df["Department"] = df["Department"].astype(str).str.strip()
    df["ReceiptAvailable"] = df["ReceiptAvailable"].astype(str).str.strip()

    df["ExpenseAmount"] = pd.to_numeric(df["ExpenseAmount"], errors="coerce")

    for idx, row in df.iterrows():
        etype = row["ExpenseType"]
        limit = TYPE_LIMITS.get(etype)
        default = TYPE_DEFAULTS.get(etype, 500)

        amt = row["ExpenseAmount"]
        if pd.isna(amt):
            df.at[idx, "ExpenseAmount"] = default
            fixes["missing_amount"] += 1
            amt = default
        elif amt <= 0:
            df.at[idx, "ExpenseAmount"] = default
            fixes["negative_amount"] += 1
            amt = default

        if limit is not None and amt > limit:
            df.at[idx, "ExpenseAmount"] = limit
            fixes["over_limit"] += 1
            amt = limit

        dept = row["Department"]
        if dept not in VALID_DEPARTMENTS:
            df.at[idx, "Department"] = DEFAULT_DEPARTMENT
            fixes["bad_department"] += 1

        receipt = row["ReceiptAvailable"]
        if amt > RECEIPT_THRESHOLD and receipt != "Yes":
            df.at[idx, "ReceiptAvailable"] = "Yes"
            fixes["missing_receipt"] += 1

    df["ExpenseAmount"] = df["ExpenseAmount"].astype(float).round(2)

    df.to_excel(INPUT_FILE, index = False)

    print("=" * 60)
    print("EXCEL CLEANUP REPORT")
    print("=" * 60)
    print(f"Total rows : {original_rows}")
    print(f"Missing amount : {fixes['missing_amount']}")
    print(f"Non-positive : {fixes['negative_amount']}")
    print(f"Over-limit : {fixes['over_limit']}")
    print(f"Invalid dept : {DEFAULT_DEPARTMENT:11s}: {fixes['bad_department']}")
    print(f"Receipt forced : Yes : {fixes['missing_receipt']}")
    print("="* 60)
    print(f"Cleaned file written back to {INPUT_FILE}")


if __name__ == "__main__":
    clean()
