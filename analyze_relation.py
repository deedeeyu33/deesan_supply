import pyreadstat
import pandas as pd
import numpy as np

file_path = "data/relation.dta"
print(f"Reading first 10000 rows from {file_path}...")

# Read metadata first to get column names
_, meta = pyreadstat.read_dta(file_path, metadataonly=True)
print("\n1. Column names:")
for i, col in enumerate(meta.column_names):
    print(f"  {i+1}. {col}")

# Now read first 10000 rows
df, _ = pyreadstat.read_dta(file_path, row_limit=10000)
print(f"\nLoaded {len(df)} rows (up to 10000).")

print("\n2. Data types:")
for col in df.columns:
    dtype = df[col].dtype
    print(f"  {col}: {dtype}")

print("\n3. First 5 rows:")
print(df.head())

# 4. Find column like 'relation_type' (case-insensitive)
relation_col = None
for col in df.columns:
    if 'relation' in col.lower():
        relation_col = col
        break
if relation_col is None:
    # maybe column 'rel_type' exists (from column list)
    if 'rel_type' in df.columns:
        relation_col = 'rel_type'
if relation_col:
    print(f"\n4. Unique values and counts for '{relation_col}':")
    value_counts = df[relation_col].value_counts(dropna=False)
    for val, count in value_counts.items():
        print(f"  {val}: {count}")
else:
    print("\n4. No column containing 'relation' or 'rel_type' found.")
    # Show all column names for reference
    print("   Available columns:", list(df.columns))

print("\n5. Missing rate for each column:")
for col in df.columns:
    missing = df[col].isna().sum()
    total = len(df)
    missing_rate = missing / total
    print(f"  {col}: {missing}/{total} ({missing_rate:.2%})")

print("\nDone.")