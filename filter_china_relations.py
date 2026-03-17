#!/usr/bin/env python3
"""
filter_china_relations.py - Filter relation.dta for Chinese companies
Uses china_companies set to filter rows where source_company_id or target_company_id is Chinese.
Processes the 19GB file in chunks to avoid memory overflow.
"""

import sys
import pandas as pd
import time
from pathlib import Path

# Configuration
RELATION_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation_china.csv')
CHUNKSIZE = 50000  # Adjust based on available memory

print("=" * 70)
print("FILTER RELATION.DTA FOR CHINESE COMPANIES")
print("=" * 70)
print(f"Input file: {RELATION_FILE} ({RELATION_FILE.stat().st_size/(1024**3):.1f} GB)")
print(f"Output file: {OUTPUT_FILE}")
print(f"Chunk size: {CHUNKSIZE:,} rows")

# Load Chinese company IDs
print(f"\n📂 Loading Chinese company IDs...")
try:
    from china_companies import china_companies
    print(f"✅ Loaded {len(china_companies):,} Chinese company IDs")
except ImportError:
    print("❌ Could not import china_companies")
    print("   Please run get_china_set.py or china_companies.py first")
    sys.exit(1)

# Check file exists
if not RELATION_FILE.exists():
    print(f"❌ Error: {RELATION_FILE} not found")
    sys.exit(1)

# Check if pyreadstat is available
try:
    import pyreadstat
    print(f"✅ pyreadstat available for efficient reading")
except ImportError:
    print(f"❌ pyreadstat not installed")
    print(f"   Install with: pip install pyreadstat")
    sys.exit(1)

# Get metadata
print(f"\n📊 Reading metadata...")
metadata_result = pyreadstat.read_dta(RELATION_FILE, metadataonly=True)
metadata = metadata_result[1]
total_rows = metadata.number_rows
column_names = metadata.column_names

print(f"   Total rows: {total_rows:,}")
print(f"   Columns: {len(column_names)}")

# Check required columns exist
required_cols = ['source_company_id', 'target_company_id']
for col in required_cols:
    if col not in column_names:
        print(f"❌ Required column '{col}' not found")
        print(f"   Available columns: {column_names}")
        sys.exit(1)

print(f"\n🔍 Filtering rows where source or target company is Chinese...")
print(f"   Chinese company IDs in set: {len(china_companies):,}")

# Process file in chunks
total_processed = 0
total_filtered = 0
chunks_processed = 0
start_time = time.time()

# Open output file for writing
first_chunk = True

try:
    reader = pyreadstat.read_dta(RELATION_FILE, iterator=True, chunksize=CHUNKSIZE)

    for chunk in reader:
        chunks_processed += 1
        total_processed += len(chunk)

        # Filter rows where source or target company is Chinese
        # Convert IDs to string for comparison with set
        source_mask = chunk['source_company_id'].astype(str).isin(china_companies)
        target_mask = chunk['target_company_id'].astype(str).isin(china_companies)
        mask = source_mask | target_mask
        filtered_chunk = chunk[mask]
        total_filtered += len(filtered_chunk)

        # Write filtered chunk to CSV
        if len(filtered_chunk) > 0:
            mode = 'w' if first_chunk else 'a'
            header = first_chunk
            filtered_chunk.to_csv(OUTPUT_FILE, mode=mode, header=header, index=False)
            first_chunk = False

        # Progress reporting
        if chunks_processed % 10 == 0:
            elapsed = time.time() - start_time
            rows_per_sec = total_processed / elapsed if elapsed > 0 else 0
            percent = (total_processed / total_rows) * 100
            print(f"   Chunk {chunks_processed}: {total_processed:,} rows "
                  f"({percent:.1f}%), {total_filtered:,} filtered, "
                  f"{rows_per_sec:.0f} rows/sec")

    elapsed = time.time() - start_time

    print(f"\n✅ PROCESSING COMPLETE")
    print(f"   Time: {elapsed:.1f} seconds")
    print(f"   Total rows processed: {total_processed:,}")
    print(f"   Chinese-related rows: {total_filtered:,}")
    print(f"   Percentage: {total_filtered/total_processed*100:.2f}%")
    print(f"   Output file: {OUTPUT_FILE}")

    if OUTPUT_FILE.exists():
        output_size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)
        print(f"   Output size: {output_size_mb:.1f} MB")

    # Show sample of filtered data
    if total_filtered > 0:
        print(f"\n📋 SAMPLE OF FILTERED DATA (first 3 rows):")
        df_sample = pd.read_csv(OUTPUT_FILE, nrows=3)
        print(df_sample.to_string())

except Exception as e:
    print(f"\n❌ ERROR: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print(f"\n" + "=" * 70)
print("FILTERING COMPLETE")
print("=" * 70)