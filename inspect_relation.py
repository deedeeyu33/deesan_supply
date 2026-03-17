#!/usr/bin/env python3
"""
inspect_relation.py - Read first 100 rows from relation.dta using pyreadstat
Memory efficient: only loads 100 rows, not the entire 19GB file
"""

import sys
import pandas as pd
from pathlib import Path

# Configuration
INPUT_FILE = Path('data/relation.dta')
ROW_LIMIT = 100

print("=" * 70)
print("INSPECT relation.dta - First 100 rows")
print("=" * 70)
print(f"Input file: {INPUT_FILE}")
print(f"Row limit: {ROW_LIMIT:,} rows")

# Check file exists
if not INPUT_FILE.exists():
    print(f"❌ Error: {INPUT_FILE} not found")
    sys.exit(1)

try:
    import pyreadstat
    print("✅ pyreadstat available for efficient reading")
except ImportError:
    print("❌ pyreadstat not installed")
    print("   Install with: pip install pyreadstat")
    sys.exit(1)

try:
    # Step 1: Read metadata first (fast, no data loaded)
    print("\n📊 Reading metadata...")
    metadata_result = pyreadstat.read_dta(INPUT_FILE, metadataonly=True)
    metadata = metadata_result[1]  # Second element contains metadata

    total_rows = metadata.number_rows
    total_cols = len(metadata.column_names)
    file_label = metadata.file_label if hasattr(metadata, 'file_label') else "N/A"

    print(f"   Total rows in file: {total_rows:,}")
    print(f"   Total columns: {total_cols}")
    print(f"   File label: {file_label}")

    # Step 2: Read only first 100 rows
    print(f"\n📖 Reading first {ROW_LIMIT:,} rows...")
    df, meta = pyreadstat.read_dta(
        INPUT_FILE,
        row_limit=ROW_LIMIT
    )

    print(f"✅ Successfully loaded {len(df)} rows, {len(df.columns)} columns")
    print(f"   Memory usage: ~{df.memory_usage(deep=True).sum() / 1024:.1f} KB")

    # Step 3: Print column names
    print(f"\n" + "=" * 70)
    print("COLUMN NAMES (alphabetical order):")
    print("=" * 70)

    columns_sorted = sorted(df.columns.tolist())
    for i, col in enumerate(columns_sorted, 1):
        dtype = str(df[col].dtype)
        print(f"{i:3d}. {col:<35} [{dtype}]")

    # Step 4: Print first 5 rows
    print(f"\n" + "=" * 70)
    print("FIRST 5 ROWS:")
    print("=" * 70)

    # Use pandas display options for better formatting
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', None)
    pd.set_option('display.max_colwidth', 30)

    print(df.head(5).to_string())

    # Step 5: Additional information
    print(f"\n" + "=" * 70)
    print("DATA TYPES SUMMARY:")
    print("=" * 70)

    dtype_counts = df.dtypes.value_counts()
    for dtype, count in dtype_counts.items():
        print(f"   {dtype}: {count} columns")

    # Identify date columns
    date_cols = [col for col in df.columns if 'date' in col.lower() or col in ['start_', 'end_']]
    if date_cols:
        print(f"\n📅 POTENTIAL DATE COLUMNS:")
        for col in date_cols:
            dtype = df[col].dtype
            unique_count = df[col].nunique()
            sample_value = df[col].iloc[0] if len(df) > 0 else "N/A"
            print(f"   {col}: dtype={dtype}, unique values={unique_count}, sample='{sample_value}'")

    # Missing values summary
    print(f"\n🔍 MISSING VALUES IN FIRST {ROW_LIMIT} ROWS:")
    missing_counts = df.isnull().sum()
    missing_cols = missing_counts[missing_counts > 0]

    if len(missing_cols) > 0:
        for col, count in missing_cols.head(10).items():  # Show top 10
            percent = (count / len(df)) * 100
            print(f"   {col}: {count} missing ({percent:.1f}%)")
    else:
        print("   No missing values in first 100 rows")

    print(f"\n" + "=" * 70)
    print("INSPECTION COMPLETE")
    print("=" * 70)
    print(f"File: {INPUT_FILE}")
    print(f"Sample size: {len(df)} rows, {len(df.columns)} columns")
    print(f"Total file size: {total_rows:,} rows, {total_cols} columns")

except Exception as e:
    print(f"\n❌ ERROR: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)