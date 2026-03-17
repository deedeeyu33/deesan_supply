#!/usr/bin/env python3
"""
create_china_set.py - Extract Chinese company IDs from company-china.csv
Creates a set of unique company_id values for filtering large datasets.
"""

import pandas as pd
import sys
import time
from pathlib import Path

# Configuration
INPUT_FILE = Path('data/company-china.csv')
COMPANY_ID_COLUMN = 'company_id'

print("=" * 70)
print("CREATE CHINA COMPANY SET")
print("=" * 70)
print(f"Input file: {INPUT_FILE}")
print(f"Company ID column: {COMPANY_ID_COLUMN}")

# Check file exists
if not INPUT_FILE.exists():
    print(f"❌ Error: {INPUT_FILE} not found")
    sys.exit(1)

# Get file size
file_size_mb = INPUT_FILE.stat().st_size / (1024 * 1024)
print(f"File size: {file_size_mb:.1f} MB")
print(f"Lines in file: {sum(1 for _ in open(INPUT_FILE)):,}")

try:
    # Step 1: Read only the company_id column (memory efficient)
    print(f"\n📖 Reading {COMPANY_ID_COLUMN} column...")
    start_time = time.time()

    # Use pandas read_csv with usecols to read only needed column
    df = pd.read_csv(
        INPUT_FILE,
        usecols=[COMPANY_ID_COLUMN],
        dtype={COMPANY_ID_COLUMN: str}  # Read as string to preserve IDs
    )

    elapsed = time.time() - start_time
    print(f"✅ Loaded {len(df):,} rows in {elapsed:.1f} seconds")

    # Step 2: Convert to set (automatically removes duplicates)
    print(f"\n🔄 Converting to set (removing duplicates)...")
    china_companies = set(df[COMPANY_ID_COLUMN].dropna().astype(str).tolist())

    # Step 3: Print statistics
    print(f"\n📊 STATISTICS:")
    print(f"   Total rows in file: {len(df):,}")
    print(f"   Unique company IDs: {len(china_companies):,}")
    print(f"   Duplicate rows: {len(df) - len(china_companies):,}")

    if len(china_companies) > 0:
        # Show sample of company IDs
        print(f"\n🔍 SAMPLE OF COMPANY IDs (first 10):")
        sample_ids = sorted(list(china_companies))[:10]
        for i, company_id in enumerate(sample_ids, 1):
            print(f"   {i:3d}. {company_id}")

        # Check data type distribution
        print(f"\n📈 DATA TYPE ANALYSIS:")
        print(f"   Example ID: {sample_ids[0] if sample_ids else 'N/A'}")
        print(f"   ID length range: {min(len(str(id)) for id in china_companies) if china_companies else 'N/A'} "
              f"to {max(len(str(id)) for id in china_companies) if china_companies else 'N/A'} characters")

        # Check for potential numeric vs string IDs
        numeric_ids = sum(1 for id in china_companies if str(id).isdigit())
        print(f"   Numeric-only IDs: {numeric_ids:,} ({numeric_ids/len(china_companies)*100:.1f}%)")

        # Save the set for later use (optional)
        print(f"\n💾 Set 'china_companies' created in memory")
        print(f"   Use this set to filter other datasets")

        # Example usage
        print(f"\n💡 EXAMPLE USAGE:")
        print(f"   # Check if a company_id is Chinese")
        print(f"   company_id = '100021687'")
        print(f"   is_chinese = company_id in china_companies")
        print(f"   # Result: {'100021687' in china_companies}")

    else:
        print(f"\n⚠️  WARNING: No company IDs found!")

    print(f"\n" + "=" * 70)
    print("PROCESSING COMPLETE")
    print("=" * 70)
    print(f"Set 'china_companies' contains {len(china_companies):,} unique Chinese company IDs")

    # Return the set for interactive use
    print(f"\nThe set is available as 'china_companies' variable")

except Exception as e:
    print(f"\n❌ ERROR: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)