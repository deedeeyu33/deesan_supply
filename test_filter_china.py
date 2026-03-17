#!/usr/bin/env python3
"""
Test version: Process large relation.dta in chunks with small target
"""

import sys
import pandas as pd
import time
from pathlib import Path

# Configuration
RELATION_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation_sample_test.csv')
CHUNKSIZE = 50000
TARGET_ROWS = 100  # Small target for testing

print("=" * 70)
print("TEST FILTER RELATION.DTA")
print("=" * 70)

# Load Chinese company IDs
print(f"\n📂 Loading Chinese company IDs...")
try:
    from china_companies import china_companies
    print(f"✅ Loaded {len(china_companies):,} Chinese company IDs")
except ImportError:
    print("⚠️  Could not import china_companies, loading from text file...")
    try:
        china_file = Path('data/china_company_ids.txt')
        with open(china_file, 'r') as f:
            china_companies = set(line.strip() for line in f)
        print(f"✅ Loaded {len(china_companies):,} Chinese company IDs from {china_file}")
    except Exception as e:
        print(f"❌ Failed to load Chinese company IDs: {e}")
        sys.exit(1)

# Check if pyreadstat is available
try:
    import pyreadstat
    print(f"✅ pyreadstat available")
except ImportError:
    print(f"❌ pyreadstat not installed")
    sys.exit(1)

# Check file exists
if not RELATION_FILE.exists():
    print(f"❌ Error: {RELATION_FILE} not found")
    sys.exit(1)

# Get metadata
print(f"\n📊 Reading metadata...")
try:
    metadata_result = pyreadstat.read_dta(RELATION_FILE, metadataonly=True)
    metadata = metadata_result[1]
    total_rows = metadata.number_rows
    column_names = metadata.column_names
    print(f"   Total rows in file: {total_rows:,}")
    print(f"   Columns: {len(column_names)}")
    print(f"   First 5 columns: {column_names[:5]}")
except Exception as e:
    print(f"⚠️  Could not read metadata: {e}")
    total_rows = None

# Process only first 3 chunks for testing
print(f"\n🔍 Processing first 3 chunks only...")
collected_rows = 0
total_processed = 0
chunks_processed = 0
filtered_chunks = []
start_time = time.time()

try:
    reader = pyreadstat.read_dta(RELATION_FILE, chunksize=CHUNKSIZE)

    for chunk in reader:
        chunks_processed += 1
        total_processed += len(chunk)

        print(f"\n--- Chunk {chunks_processed} ---")
        print(f"   Chunk shape: {chunk.shape}")
        print(f"   start_ dtype: {chunk['start_'].dtype}")
        print(f"   Sample start_ values: {chunk['start_'].iloc[:3].tolist()}")
        print(f"   Sample source_company_id: {chunk['source_company_id'].iloc[:3].tolist()}")
        print(f"   Sample target_company_id: {chunk['target_company_id'].iloc[:3].tolist()}")

        # Extract year
        if chunk['start_'].dtype == 'datetime64[ns]':
            years = chunk['start_'].dt.year
            print(f"   Year extraction: datetime, sample years: {years.iloc[:3].tolist()}")
        else:
            years = chunk['start_'].str[:4].astype(int)
            print(f"   Year extraction: string, sample years: {years.iloc[:3].tolist()}")

        # Filter for year >= 2018
        year_mask = years >= 2018
        year_count = year_mask.sum()
        print(f"   Rows with year >= 2018: {year_count:,}")

        if not year_mask.any():
            filtered_chunk = pd.DataFrame(columns=chunk.columns)
        else:
            # Check China membership on year-filtered rows
            source_mask = chunk.loc[year_mask, 'source_company_id'].astype(str).isin(china_companies)
            target_mask = chunk.loc[year_mask, 'target_company_id'].astype(str).isin(china_companies)
            china_mask = source_mask | target_mask
            china_count = china_mask.sum()
            print(f"   Chinese companies in year-filtered rows: {china_count:,}")

            # Get indices
            year_indices = chunk.index[year_mask]
            china_indices = year_indices[china_mask]
            filtered_chunk = chunk.loc[china_indices]

        print(f"   Filtered rows in this chunk: {len(filtered_chunk):,}")

        if len(filtered_chunk) > 0:
            filtered_chunks.append(filtered_chunk)
            collected_rows += len(filtered_chunk)

        # Stop after 3 chunks or if we have enough rows
        if chunks_processed >= 3 or collected_rows >= TARGET_ROWS:
            print(f"\n✅ Finished processing {chunks_processed} chunks")
            break

except Exception as e:
    print(f"\n❌ ERROR: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

# Show summary
print(f"\n" + "=" * 70)
print("TEST SUMMARY")
print("=" * 70)
print(f"Chunks processed: {chunks_processed}")
print(f"Total rows processed: {total_processed:,}")
print(f"Rows collected: {collected_rows:,}")

if collected_rows > 0:
    result_df = pd.concat(filtered_chunks, ignore_index=True)
    print(f"\n📊 COLLECTED DATA INFO:")
    print(f"   Shape: {result_df.shape}")
    print(f"   Columns: {list(result_df.columns)}")

    # Show first few rows
    print(f"\n📄 FIRST 5 ROWS:")
    print(result_df.head().to_string())

print(f"\n⏱️  Time elapsed: {time.time() - start_time:.1f} seconds")