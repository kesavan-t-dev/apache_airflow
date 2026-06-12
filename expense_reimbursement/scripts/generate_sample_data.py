"""
Generate a sample Excel file for testing the Employee Expense Reimbursement pipeline.
Run this locally (outside Docker) to create data/EmployeeExpenseClaims.xlsx
"""
import pandas as pd
import random
from datetime import datetime, timedelta
import os

os.makedirs("data", exist_ok=True)

departments = ["IT", "HR", "Finance", "Operations", "Sales", "Marketing"]
expense_types = ["Travel", "Food", "Hotel", "Fuel", "Medical", "Internet", "Training"]
currencies = ["USD", "INR"]

def generate_data(n=100):
    data = []
    for i in range(n):
        emp_id = f"EMP{random.randint(10000, 99999)}"
        exp_date = datetime.now() - timedelta(days=random.randint(0, 90))
        etype = random.choice(expense_types)

        # Occasionally create bad data for testing
        amount = round(random.uniform(200, 12000), 2)
        if random.random() < 0.05:   # 5% over limit cases
            amount = round(random.uniform(6000, 15000), 2)

        receipt = random.choice(["Yes", "No"])
        approval = "Yes" if amount > 3000 else random.choice(["Yes", "No"])

        data.append({
            "EmployeeID": emp_id,
            "EmployeeName": f"Employee {i}",
            "Department": random.choice(departments),
            "ManagerID": f"EMP{random.randint(1000, 2000)}",
            "JoiningDate": (datetime.now() - timedelta(days=random.randint(365, 2000))).date(),
            "ExpenseID": f"EXP{random.randint(100000, 999999)}",
            "ExpenseDate": exp_date.date(),
            "ExpenseType": etype,
            "ExpenseAmount": amount,
            "Currency": random.choice(currencies),
            "VendorName": f"Vendor {random.randint(1, 50)}",
            "ReceiptAvailable": receipt,
            "ApprovalRequired": approval,
            "ProjectCode": f"PRJ{random.randint(100, 999)}",
            "CostCenter": f"CC{random.randint(100, 999)}",
        })

    df = pd.DataFrame(data)
    out_path = "data/EmployeeExpenseClaims.xlsx"
    df.to_excel(out_path, index=False)
    print(f"Generated {len(df)} sample records -> {out_path}")
    return out_path

if __name__ == "__main__":
    generate_data(200)
