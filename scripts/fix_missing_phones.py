"""
Script to fix missing cell phone numbers in the Excel file.
Generates placeholder phone numbers for empty cells.
"""
import pandas as pd
import random

file_path = r"D:\Training\Tasks\SQL\apache_airflow\data\BulkTestChelseaData-Copy.xlsx"

# Read the Excel file
df = pd.read_excel(file_path)

print(f"Total rows: {len(df)}")
print(f"Rows with missing cell phone BEFORE: {df['CellPhoneNumber'].isna().sum()}")

# Fix missing phone numbers - generate placeholder
def generate_phone(row):
    if pd.isna(row['CellPhoneNumber']) or str(row['CellPhoneNumber']).strip() == '':
        # Generate a placeholder phone number (South African format)
        return f"000000{random.randint(1000, 9999)}"
    return row['CellPhoneNumber']

df['CellPhoneNumber'] = df.apply(generate_phone, axis=1)

print(f"Rows with missing cell phone AFTER: {df['CellPhoneNumber'].isna().sum()}")

# Save back to Excel
df.to_excel(file_path, index=False)
print(f"Updated Excel file saved: {file_path}")

# Show which rows were fixed
print("\nRows that were fixed:")
for i, row in df[df['CellPhoneNumber'].astype(str).str.startswith('000000')].iterrows():
    print(f"  {row['FirstName']} {row['Surname']} -> {row['CellPhoneNumber']}")
