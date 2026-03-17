#!/usr/bin/env python3
"""
filter_china_2018.py - Process large relation.dta (20GB) in chunks
Filter criteria:
1. source_company_id (or source_company) in china_companies OR target_company_id (or target_company) in china_companies
2. year >= 2018 (based on start_ column)
3. Stop after collecting 20,000 rows
Memory-efficient: processes 50,000 rows at a time, never loads entire dataset
"""

import sys
import pandas as pd
import time
from pathlib import Path

# Configuration
RELATION_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation_sample.2018.csv')
CHUNKSIZE = 50000
TARGET_ROWS = 20000

print("=" * 70)
print("FILTER RELATION.DTA FOR CHINESE COMPANIES (2018+)")
print("=" * 70)
print(f"Input file: {RELATION_FILE} ({RELATION_FILE.stat().st_size/(1024**3):.1f} GB)")
print(f"Output file: {OUTPUT_FILE}")
print(f"Chunk size: {CHUNKSIZE:,} rows")
print(f"Target rows to collect: {TARGET_ROWS:,}")
print(f"Filter criteria:")
print(f"  1. source_company_id OR target_company_id is Chinese")
print(f"  2. Year >= 2018 (based on start_ column)")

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
    print(f"✅ pyreadstat available for efficient reading")
except ImportError:
    print(f"❌ pyreadstat not installed")
    print(f"   Install with: pip install pyreadstat")
    sys.exit(1)

# Check file exists
if not RELATION_FILE.exists():
    print(f"❌ Error: {RELATION_FILE} not found")
    sys.exit(1)

# Get metadata to show progress
print(f"\n📊 Reading metadata...")
try:
    metadata_result = pyreadstat.read_dta(RELATION_FILE, metadataonly=True)
    metadata = metadata_result[1]
    total_rows = metadata.number_rows
    column_names = metadata.column_names
    print(f"   Total rows in file: {total_rows:,}")
    print(f"   Columns: {len(column_names)}")
except Exception as e:
    print(f"⚠️  Could not read metadata: {e}")
    total_rows = None

# Map possible column names (user might have source_company or source_company_id)
possible_pairs = [
    ('source_company_id', 'target_company_id'),
    ('source_company', 'target_company'),
    ('source', 'target')
]

# Find which pair exists in the dataset
source_col = None
target_col = None
for src_candidate, tgt_candidate in possible_pairs:
    if src_candidate in column_names and tgt_candidate in column_names:
        source_col = src_candidate
        target_col = tgt_candidate
        print(f"✅ Found columns: {source_col}, {target_col}")
        break

if not source_col or not target_col:
    print(f"❌ Could not find source/target company columns in dataset")
    print(f"   Available columns: {column_names}")
    print(f"   Tried patterns: {', '.join([f'{src}/{tgt}' for src, tgt in possible_pairs])}")
    sys.exit(1)

# Check start_ column exists
if 'start_' not in column_names:
    print(f"❌ Required column 'start_' not found")
    print(f"   Available columns: {column_names}")
    sys.exit(1)

# Process file in chunks
print(f"\n🔍 Starting chunked processing...")
collected_rows = 0
total_processed = 0
chunks_processed = 0
filtered_chunks = []  # List to store filtered DataFrames
start_time = time.time()

try:
    # Calculate total chunks and process using row_offset for efficient chunking
    total_chunks = (total_rows + CHUNKSIZE - 1) // CHUNKSIZE
    print(f"   Total chunks to process: {total_chunks:,}")

    for chunk_idx in range(total_chunks):
        chunks_processed += 1
        offset = chunk_idx * CHUNKSIZE

        # Read chunk using row_offset (memory efficient)
        chunk, _ = pyreadstat.read_dta(
            RELATION_FILE,
            row_offset=offset,
            row_limit=CHUNKSIZE
        )

        # If chunk is empty, we've reached end of file
        if len(chunk) == 0:
            break

        total_processed += len(chunk)

        # Extract year from start_ column (handle both string and datetime)
        # Efficient year extraction without modifying original data
        start_dtype = chunk['start_'].dtype

        if pd.api.types.is_datetime64_any_dtype(start_dtype):
            # start_ is datetime, extract year directly
            years = chunk['start_'].dt.year
        elif pd.api.types.is_numeric_dtype(start_dtype):
            # start_ is already numeric (year as integer)
            years = chunk['start_'].astype('Int64')
        elif start_dtype == 'object':
            # start_ is string (object), extract first 4 characters
            # Handle possible NaN values and non-string objects
            try:
                # Try .str accessor first (works if all values are strings)
                year_str = chunk['start_'].str[:4]
            except AttributeError:
                # If .str fails, convert to string first (handles mixed types)
                year_str = chunk['start_'].astype(str).str[:4]
            years = pd.to_numeric(year_str, errors='coerce').astype('Int64')
        else:
            # Unknown type, try to convert
            print(f"⚠️  Unexpected dtype for start_: {start_dtype}, attempting conversion")
            try:
                chunk['start_'] = pd.to_datetime(chunk['start_'])
                years = chunk['start_'].dt.year
            except Exception as e:
                print(f"❌ Could not extract year from start_ column: {e}")
                years = pd.Series([0] * len(chunk), dtype=int)  # Default to 0

        # Filter for year >= 2018 first (reduces rows for China check)
        year_mask = years >= 2018

        # If no rows pass year filter, skip China check
        if not year_mask.any():
            filtered_chunk = pd.DataFrame(columns=chunk.columns)
        else:
            # Filter for Chinese companies only on rows that pass year filter
            # Convert IDs to string for comparison with set
            source_mask = chunk.loc[year_mask, source_col].astype(str).isin(china_companies)
            target_mask = chunk.loc[year_mask, target_col].astype(str).isin(china_companies)
            china_mask = source_mask | target_mask

            # Get indices of rows that pass both filters
            year_indices = chunk.index[year_mask]
            china_indices = year_indices[china_mask]
            filtered_chunk = chunk.loc[china_indices]

        # Add to collection if any rows match
        if len(filtered_chunk) > 0:
            filtered_chunks.append(filtered_chunk)
            collected_rows += len(filtered_chunk)

            # Progress reporting
            elapsed = time.time() - start_time
            rows_per_sec = total_processed / elapsed if elapsed > 0 else 0
            percent_total = (total_processed / total_rows * 100) if total_rows else 0

            print(f"   Chunk {chunks_processed}: {total_processed:,} processed, "
                  f"{collected_rows:,} collected ({rows_per_sec:.0f} rows/sec)")

            # Stop if we've collected enough rows
            if collected_rows >= TARGET_ROWS:
                print(f"✅ Reached target of {TARGET_ROWS:,} rows")
                break
        else:
            # Still show progress for empty chunks
            if chunks_processed % 10 == 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_processed / elapsed if elapsed > 0 else 0
                percent_total = (total_processed / total_rows * 100) if total_rows else 0
                print(f"   Chunk {chunks_processed}: {total_processed:,} processed, "
                      f"{collected_rows:,} collected ({rows_per_sec:.0f} rows/sec)")

        # Safety check: don't process more than 200 chunks (10M rows) if we're not finding matches
        if chunks_processed >= 200 and collected_rows == 0:
            print(f"⚠️  Processed {chunks_processed:,} chunks but found 0 matching rows")
            print(f"   Check your filters and data")
            break

except Exception as e:
    print(f"\n❌ ERROR during processing: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

# Combine and save results
print(f"\n💾 Saving results...")
if collected_rows == 0:
    print(f"⚠️  No rows matched the filter criteria")
    # Create output directory if it doesn't exist
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    # Create empty output file with header
    pd.DataFrame(columns=column_names).to_csv(OUTPUT_FILE, index=False)
    print(f"   Created empty output file: {OUTPUT_FILE}")
    sys.exit(0)

try:
    # Concatenate all filtered chunks
    result_df = pd.concat(filtered_chunks, ignore_index=True)

    # If we collected more than target, trim to exact target
    if len(result_df) > TARGET_ROWS:
        result_df = result_df.head(TARGET_ROWS)
        print(f"   Trimmed from {len(result_df):,} to {TARGET_ROWS:,} rows")

    # Remove the temporary 'year' column if present
    if 'year' in result_df.columns:
        result_df = result_df.drop(columns=['year'])

    # Save to CSV
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    result_df.to_csv(OUTPUT_FILE, index=False)
    elapsed_total = time.time() - start_time

    print(f"\n✅ PROCESSING COMPLETE")
    print(f"   Total time: {elapsed_total:.1f} seconds")
    print(f"   Chunks processed: {chunks_processed}")
    print(f"   Total rows processed: {total_processed:,}")
    print(f"   Rows collected: {len(result_df):,}")
    print(f"   Output file: {OUTPUT_FILE}")

    # Show file size
    if OUTPUT_FILE.exists():
        output_size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)
        print(f"   Output size: {output_size_mb:.1f} MB")

    # Show sample statistics
    print(f"\n📊 SAMPLE STATISTICS:")
    print(f"   Shape: {result_df.shape}")

    # Count Chinese source vs target
    source_chinese = result_df[source_col].astype(str).isin(china_companies).sum()
    target_chinese = result_df[target_col].astype(str).isin(china_companies).sum()
    both_chinese = (result_df[source_col].astype(str).isin(china_companies) &
                    result_df[target_col].astype(str).isin(china_companies)).sum()

    print(f"   Chinese source companies: {source_chinese:,}")
    print(f"   Chinese target companies: {target_chinese:,}")
    print(f"   Both Chinese: {both_chinese:,}")

    # Year distribution
    if 'start_' in result_df.columns:
        # Determine dtype and extract year
        start_dtype = result_df['start_'].dtype
        if pd.api.types.is_datetime64_any_dtype(start_dtype):
            years = result_df['start_'].dt.year
        elif pd.api.types.is_numeric_dtype(start_dtype):
            years = result_df['start_'].astype('Int64')
        elif start_dtype == 'object':
            # Handle object dtype (could be string or mixed)
            try:
                # Try .str accessor first (works if all values are strings)
                year_str = result_df['start_'].str[:4]
            except AttributeError:
                # If .str fails, convert to string first (handles mixed types)
                year_str = result_df['start_'].astype(str).str[:4]
            years = pd.to_numeric(year_str, errors='coerce').astype('Int64')
        else:
            # Unknown type, try to convert to datetime
            try:
                years = pd.to_datetime(result_df['start_']).dt.year
            except Exception:
                # Last resort: convert to string and extract
                year_str = result_df['start_'].astype(str).str[:4]
                years = pd.to_numeric(year_str, errors='coerce').astype('Int64')
        year_counts = years.value_counts().sort_index()
        print(f"   Year distribution:")
        for year, count in year_counts.items():
            print(f"     {year}: {count:,} rows")

    # Show first 3 rows
    print(f"\n📄 FIRST 3 ROWS:")
    print(result_df.head(3).to_string())

except Exception as e:
    print(f"\n❌ ERROR saving results: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print(f"\n" + "=" * 70)
print("FILTERING COMPLETE")
print("=" * 70)