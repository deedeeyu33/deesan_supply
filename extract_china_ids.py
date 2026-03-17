#!/usr/bin/env python3
"""
extract_china_ids.py - Extract Chinese company IDs using pyreadstat (or pandas fallback)
Creates a set called 'china_companies' for filtering large datasets.
"""

import sys
import time
from pathlib import Path

# Configuration
INPUT_FILE = Path('data/company-china.csv')
COMPANY_ID_COLUMN = 'company_id'

print("=" * 70)
print("EXTRACT CHINESE COMPANY IDs")
print("=" * 70)
print(f"Input file: {INPUT_FILE}")
print(f"Company ID column: {COMPANY_ID_COLUMN}")

# Check file exists
if not INPUT_FILE.exists():
    print(f"❌ Error: {INPUT_FILE} not found")
    sys.exit(1)

try:
    # Try pyreadstat first (for .dta files)
    print("\n🔄 Attempting pyreadstat...")
    import pyreadstat

    # Check file extension
    if INPUT_FILE.suffix.lower() == '.dta':
        print(f"✅ .dta file detected, using pyreadstat")

        # Read metadata first
        metadata_result = pyreadstat.read_dta(INPUT_FILE, metadataonly=True)
        metadata = metadata_result[1]
        total_rows = metadata.number_rows
        column_names = metadata.column_names

        print(f"📊 File metadata:")
        print(f"   Total rows: {total_rows:,}")
        print(f"   Columns: {len(column_names)}")
        print(f"   Column names: {', '.join(column_names[:5])}{'...' if len(column_names) > 5 else ''}")

        # Check if company_id column exists
        if COMPANY_ID_COLUMN not in column_names:
            print(f"❌ Column '{COMPANY_ID_COLUMN}' not found in .dta file")
            print(f"   Available columns: {column_names}")
            sys.exit(1)

        # Read only the company_id column
        print(f"\n📖 Reading '{COMPANY_ID_COLUMN}' column...")
        start_time = time.time()
        df, meta = pyreadstat.read_dta(
            INPUT_FILE,
            usecols=[COMPANY_ID_COLUMN]
        )
        elapsed = time.time() - start_time

    else:
        print(f"⚠️  File is not .dta ({INPUT_FILE.suffix}), falling back to pandas")
        raise ImportError("Not a .dta file, use pandas instead")

except ImportError:
    # pyreadstat not installed or not a .dta file
    print(f"⚠️  pyreadstat not suitable, using pandas")

    import pandas as pd

    # Get file size
    file_size_mb = INPUT_FILE.stat().st_size / (1024 * 1024)
    print(f"📊 File info:")
    print(f"   File size: {file_size_mb:.1f} MB")
    print(f"   Format: CSV")

    # Read first row to get column names
    with open(INPUT_FILE, 'r') as f:
        header = f.readline().strip()
        column_names = header.split(',')
        print(f"   Columns: {len(column_names)}")
        print(f"   Column names: {', '.join(column_names[:5])}{'...' if len(column_names) > 5 else ''}")

    # Check if company_id column exists
    if COMPANY_ID_COLUMN not in column_names:
        print(f"❌ Column '{COMPANY_ID_COLUMN}' not found in CSV file")
        print(f"   Available columns: {column_names}")
        sys.exit(1)

    # Read only the company_id column
    print(f"\n📖 Reading '{COMPANY_ID_COLUMN}' column...")
    start_time = time.time()
    df = pd.read_csv(
        INPUT_FILE,
        usecols=[COMPANY_ID_COLUMN],
        dtype={COMPANY_ID_COLUMN: str}
    )
    elapsed = time.time() - start_time

except Exception as e:
    print(f"❌ Error reading file: {e}")
    sys.exit(1)

print(f"✅ Loaded {len(df):,} rows in {elapsed:.1f} seconds")

# Step 2: Convert to set (remove duplicates)
print(f"\n🔄 Converting to set (removing duplicates)...")
china_companies = set(df[COMPANY_ID_COLUMN].dropna().astype(str).tolist())

# Step 3: Print results
print(f"\n" + "=" * 70)
print("RESULTS")
print("=" * 70)
print(f"Total rows in file: {len(df):,}")
print(f"Unique Chinese company IDs: {len(china_companies):,}")
print(f"Duplicate rows: {len(df) - len(china_companies):,}")

if len(china_companies) > 0:
    print(f"\n🔍 SAMPLE IDs (first 20):")
    sample_ids = sorted(list(china_companies))[:20]
    for i in range(0, len(sample_ids), 5):
        chunk = sample_ids[i:i+5]
        print(f"   " + "  ".join(f"{id:>12}" for id in chunk))

    # Verify with a known Chinese company ID from the sample data
    test_id = '100021687'  # From the sample data
    print(f"\n✅ VERIFICATION:")
    print(f"   Test ID {test_id} in set: {test_id in china_companies}")

print(f"\n" + "=" * 70)
print("SET CREATED: 'china_companies'")
print("=" * 70)
print(f"The set 'china_companies' is now available in memory")
print(f"It contains {len(china_companies):,} unique Chinese company IDs")

# Save to file for later use (optional)
output_file = Path('data/china_company_ids.txt')
try:
    with open(output_file, 'w') as f:
        for company_id in sorted(china_companies):
            f.write(f"{company_id}\n")
    print(f"\n💾 IDs saved to: {output_file}")
except Exception as e:
    print(f"⚠️  Could not save to file: {e}")

print(f"\n" + "=" * 70)
print("USAGE EXAMPLE FOR FILTERING:")
print("=" * 70)
print(f"# Filter relation.dta for Chinese companies")
print(f"import pyreadstat")
print(f"df_relation, meta = pyreadstat.read_dta('data/relation.dta', row_limit=1000)")
print(f"# Filter rows where source_company_id or target_company_id is Chinese")
print(f"chinese_rows = df_relation[")
print(f"    df_relation['source_company_id'].isin(china_companies) |")
print(f"    df_relation['target_company_id'].isin(china_companies)")
print(f"]")
print(f"print(f'Chinese-related rows: {{len(chinese_rows):,}}')")