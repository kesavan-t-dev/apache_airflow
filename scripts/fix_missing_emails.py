"""
Script to fix missing emails in the Excel file.
Generates email addresses based on first_name + surname.
"""
import pandas as pd

file_path = r"D:\Training\Tasks\SQL\apache_airflow\data\BulkTestChelseaData-Copy.xlsx"

# Read the Excel file
df = pd.read_excel(file_path)

print(f"Total rows: {len(df)}")
print(f"Rows with missing email BEFORE: {df['PersonalEmailAddress'].isna().sum()}")

# Fix missing emails - generate from name
def generate_email(row):
    if pd.isna(row['PersonalEmailAddress']) or str(row['PersonalEmailAddress']).strip() == '':
        first = str(row.get('FirstName', '')).lower().replace(' ', '')
        last = str(row.get('Surname', '')).lower().replace(' ', '')
        # Remove special characters
        first = ''.join(c for c in first if c.isalnum())
        last = ''.join(c for c in last if c.isalnum())
        return f"{first}{last}@example.com"
    return row['PersonalEmailAddress']

df['PersonalEmailAddress'] = df.apply(generate_email, axis=1)

print(f"Rows with missing email AFTER: {df['PersonalEmailAddress'].isna().sum()}")

# Save back to Excel
df.to_excel(file_path, index=False)
print(f"Updated Excel file saved: {file_path}")

# Show a few examples of generated emails
print("\nSample of generated emails:")
for i, row in df[df['PersonalEmailAddress'].str.contains('@example.com', na=False)].head(5).iterrows():
    print(f"  {row['FirstName']} {row['Surname']} -> {row['PersonalEmailAddress']}")
