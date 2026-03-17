#!/usr/bin/env python3
"""
Extract last 10,000 rows from relation.dta using pyreadstat's row_offset.
Memory efficient: only reads the needed rows, not the entire 19GB file.
"""

import pandas as pd
import sys
import time
from pathlib import Path

# Configuration
INPUT_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation-sample.csv')
ROWS_TO_EXTRACT = 10000

print("=" * 70)
print("SMART EXTRACTION: Last 10,000 rows from relation.dta")
print("=" * 70)
print(f"Input: {INPUT_FILE}")
print(f"Output: {OUTPUT_FILE}")
print(f"Rows to extract: {ROWS_TO_EXTRACT:,}")

# Check file exists
if not INPUT_FILE.exists():
    print(f"❌ Error: {INPUT_FILE} not found")
    sys.exit(1)

# Try to use pyreadstat for efficient reading
try:
    import pyreadstat
    print("✅ pyreadstat available for efficient reading")

    # Step 1: Get metadata (fast, doesn't load data)
    print("\n📊 Reading metadata...")
    start_meta = time.time()
    result = pyreadstat.read_dta(INPUT_FILE, metadataonly=True)
    metadata = result[1]  # Second element contains metadata
    total_rows = metadata.number_rows
    elapsed_meta = time.time() - start_meta
    print(f"   Total rows in file: {total_rows:,}")
    print(f"   Metadata read in {elapsed_meta:.1f} seconds")

    if total_rows <= ROWS_TO_EXTRACT:
        print(f"⚠️  File has only {total_rows:,} rows (≤ requested {ROWS_TO_EXTRACT:,})")
        print(f"   Reading all rows...")
        row_offset = 0
        row_limit = total_rows
    else:
        row_offset = total_rows - ROWS_TO_EXTRACT
        row_limit = ROWS_TO_EXTRACT

    print(f"\n🎯 Reading only rows {row_offset:,} to {row_offset + row_limit:,}")
    print(f"   (last {row_limit:,} rows)")

    # Step 2: Read only the needed rows
    print("📖 Reading data...")
    start_read = time.time()
    df, meta = pyreadstat.read_dta(
        INPUT_FILE,
        row_offset=row_offset,
        row_limit=row_limit
    )
    elapsed_read = time.time() - start_read

    print(f"✅ Read {len(df):,} rows in {elapsed_read:.1f} seconds")
    print(f"   Speed: {len(df)/elapsed_read:.0f} rows/sec")

except ImportError:
    print("❌ pyreadstat not installed")
    print("   Please install: pip install pyreadstat")
    sys.exit(1)
except Exception as e:
    print(f"❌ Error using pyreadstat: {e}")
    sys.exit(1)

# Step 3: Save to CSV
print(f"\n💾 Saving to {OUTPUT_FILE}...")
start_save = time.time()
df.to_csv(OUTPUT_FILE, index=False)
elapsed_save = time.time() - start_save

print(f"✅ Saved {len(df):,} rows in {elapsed_save:.1f} seconds")

# Step 4: Show summary
output_size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)
print(f"\n📊 SUMMARY:")
print(f"   Extracted rows: {len(df):,}")
print(f"   Output size: {output_size_mb:.1f} MB")
print(f"   Columns: {len(df.columns)}")

# Show column info
print(f"\n📋 COLUMNS ({len(df.columns)} total):")
for i, col in enumerate(df.columns[:10]):  # Show first 10 columns
    dtype = str(df[col].dtype)
    print(f"   {i+1:2d}. {col:<30} {dtype}")

if len(df.columns) > 10:
    print(f"   ... and {len(df.columns) - 10} more columns")

# Show date columns if present
date_cols = [c for c in df.columns if 'date' in c.lower() or c in ['start_', 'end_']]
if date_cols:
    print(f"\n📅 DATE COLUMNS FOUND:")
    for col in date_cols[:3]:  # Show first 3 date columns
        try:
            if df[col].dtype != 'datetime64[ns]':
                df[col] = pd.to_datetime(df[col])
            min_date = df[col].min()
            max_date = df[col].max()
            print(f"   {col}: {min_date} to {max_date}")
        except Exception as e:
            print(f"   {col}: Could not parse as date")

# Show sample
print(f"\n📄 SAMPLE (first 3 rows):")
print(df.head(3).to_string())

print("\n" + "=" * 70)
print("✅ EXTRACTION COMPLETE")
print("=" * 70)
print(f"Output saved to: {OUTPUT_FILE}")
print(f"Total time: {time.time() - start_meta:.1f} seconds")