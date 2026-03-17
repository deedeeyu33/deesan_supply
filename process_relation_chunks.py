#!/usr/bin/env python3
"""
process_relation_chunks.py - Process large relation.dta (20GB) in chunks using pyreadstat
Memory-efficient processing: reads 50,000 rows at a time, never loads entire dataset.

Requirements:
1. Read dataset in chunks of 50,000 rows
2. Keep rows where source_company_id OR target_company_id is in china_companies
3. Also filter for year >= 2018 (based on start_ column)
4. Append filtered rows to result list
5. Stop once 20,000 rows collected
6. Save result as relation_sample.2018.csv
"""

import pandas as pd
import sys
import time
from pathlib import Path

# ============================================================================
# CONFIGURATION
# ============================================================================

RELATION_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation_sample.2018.csv')
CHUNKSIZE = 50000
TARGET_ROWS = 20000

print("=" * 80)
print("PROCESS LARGE RELATION.DTA IN CHUNKS")
print("=" * 80)
print(f"Input file: {RELATION_FILE} ({RELATION_FILE.stat().st_size/(1024**3):.1f} GB)")
print(f"Output file: {OUTPUT_FILE}")
print(f"Chunk size: {CHUNKSIZE:,} rows")
print(f"Target rows to collect: {TARGET_ROWS:,}")

# ============================================================================
# LOAD CHINESE COMPANY IDs
# ============================================================================

print(f"\n📂 Loading Chinese company IDs...")
try:
    # Try to import from our module
    from china_companies import china_companies
    print(f"✅ Loaded {len(china_companies):,} Chinese company IDs from china_companies.py")
except ImportError:
    print("⚠️  Could not import china_companies, trying text file...")
    try:
        china_file = Path('data/china_company_ids.txt')
        if china_file.exists():
            with open(china_file, 'r') as f:
                china_companies = set(line.strip() for line in f)
            print(f"✅ Loaded {len(china_companies):,} Chinese company IDs from {china_file}")
        else:
            print(f"❌ Chinese company IDs file not found: {china_file}")
            print(f"   Please run get_china_set.py or china_companies.py first")
            sys.exit(1)
    except Exception as e:
        print(f"❌ Failed to load Chinese company IDs: {e}")
        sys.exit(1)

# ============================================================================
# CHECK PUREADSTAT AVAILABILITY
# ============================================================================

try:
    import pyreadstat
    print(f"✅ pyreadstat available for efficient chunked reading")
except ImportError:
    print(f"❌ pyreadstat not installed")
    print(f"   Install with: pip install pyreadstat")
    sys.exit(1)

# ============================================================================
# GET FILE METADATA
# ============================================================================

print(f"\n📊 Reading file metadata...")
if not RELATION_FILE.exists():
    print(f"❌ Error: {RELATION_FILE} not found")
    sys.exit(1)

try:
    metadata_result = pyreadstat.read_dta(RELATION_FILE, metadataonly=True)
    metadata = metadata_result[1]  # Second element contains metadata
    total_rows = metadata.number_rows
    column_names = metadata.column_names

    print(f"   Total rows in file: {total_rows:,}")
    print(f"   Total columns: {len(column_names)}")

    # Check required columns exist
    required_cols = ['start_', 'source_company_id', 'target_company_id']
    missing_cols = [col for col in required_cols if col not in column_names]
    if missing_cols:
        print(f"❌ Missing required columns: {missing_cols}")
        print(f"   Available columns: {column_names}")
        sys.exit(1)

except Exception as e:
    print(f"❌ Error reading metadata: {e}")
    sys.exit(1)

# ============================================================================
# CHUNKED PROCESSING
# ============================================================================

print(f"\n🔍 Starting chunked processing...")
print(f"   Filter criteria:")
print(f"     1. source_company_id IN china_companies OR target_company_id IN china_companies")
print(f"     2. Year (from start_ column) >= 2018")

# Calculate total chunks
total_chunks = (total_rows + CHUNKSIZE - 1) // CHUNKSIZE
print(f"   Total chunks to process: {total_chunks:,}")

collected_rows = 0
total_processed = 0
chunks_processed = 0
filtered_chunks = []  # List to store filtered DataFrames
start_time = time.time()

try:
    for chunk_idx in range(total_chunks):
        chunks_processed += 1
        offset = chunk_idx * CHUNKSIZE

        # Read chunk using row_offset (memory efficient)
        chunk_start = time.time()
        chunk, _ = pyreadstat.read_dta(
            RELATION_FILE,
            row_offset=offset,
            row_limit=CHUNKSIZE
        )
        chunk_read_time = time.time() - chunk_start

        # If chunk is empty, we've reached end of file
        if len(chunk) == 0:
            print(f"   Reached end of file at chunk {chunks_processed}")
            break

        total_processed += len(chunk)

        # ====================================================================
        # EXTRACT YEAR FROM start_ COLUMN
        # ====================================================================

        # Check data type of start_ column
        start_dtype = chunk['start_'].dtype

        if pd.api.types.is_datetime64_any_dtype(start_dtype):
            # start_ is datetime, extract year directly
            years = chunk['start_'].dt.year
        elif start_dtype == 'object':
            # start_ is string (object), extract first 4 characters
            # Handle possible NaN values
            years = pd.to_numeric(chunk['start_'].str[:4], errors='coerce').astype('Int64')
        else:
            # Unknown type, try to convert
            print(f"⚠️  Unexpected dtype for start_: {start_dtype}, attempting conversion")
            try:
                chunk['start_'] = pd.to_datetime(chunk['start_'])
                years = chunk['start_'].dt.year
            except Exception as e:
                print(f"❌ Could not extract year from start_ column: {e}")
                years = pd.Series([0] * len(chunk), dtype=int)  # Default to 0

        # ====================================================================
        # APPLY FILTERS
        # ====================================================================

        # Filter 1: Year >= 2018
        year_mask = years >= 2018
        year_count = year_mask.sum()

        if year_count == 0:
            # No rows pass year filter, skip to next chunk
            filtered_chunk = pd.DataFrame(columns=chunk.columns)
        else:
            # Filter 2: Chinese companies (only on rows that pass year filter)
            # Convert IDs to string for comparison with set
            source_mask = chunk.loc[year_mask, 'source_company_id'].astype(str).isin(china_companies)
            target_mask = chunk.loc[year_mask, 'target_company_id'].astype(str).isin(china_companies)
            china_mask = source_mask | target_mask
            china_count = china_mask.sum()

            # Get indices of rows that pass both filters
            year_indices = chunk.index[year_mask]
            china_indices = year_indices[china_mask]
            filtered_chunk = chunk.loc[china_indices]

        # ====================================================================
        # COLLECT RESULTS
        # ====================================================================

        if len(filtered_chunk) > 0:
            filtered_chunks.append(filtered_chunk)
            collected_rows += len(filtered_chunk)

        # ====================================================================
        # PROGRESS REPORTING
        # ====================================================================

        elapsed_total = time.time() - start_time
        rows_per_sec_total = total_processed / elapsed_total if elapsed_total > 0 else 0

        # Show progress every 5 chunks or when we collect rows
        if chunks_processed % 5 == 0 or len(filtered_chunk) > 0:
            percent_total = (total_processed / total_rows) * 100
            print(f"   Chunk {chunks_processed:4d}: "
                  f"{total_processed:10,} rows processed ({percent_total:5.1f}%), "
                  f"{collected_rows:6,} collected ({rows_per_sec_total:.0f} rows/sec)")

        # ====================================================================
        # CHECK STOPPING CONDITION
        # ====================================================================

        if collected_rows >= TARGET_ROWS:
            print(f"\n✅ Reached target of {TARGET_ROWS:,} rows!")
            break

        # Safety: stop if we've processed too many chunks without finding matches
        if chunks_processed >= 200 and collected_rows == 0:
            print(f"\n⚠️  Processed {chunks_processed} chunks but found 0 matching rows")
            print(f"   Check your filters (Chinese company IDs and year >= 2018)")
            break

    elapsed_total = time.time() - start_time

except KeyboardInterrupt:
    print(f"\n⏹️  Processing interrupted by user")
    sys.exit(1)
except Exception as e:
    print(f"\n❌ ERROR during processing: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

# ============================================================================
# SAVE RESULTS
# ============================================================================

print(f"\n💾 Saving results...")

if collected_rows == 0:
    print(f"⚠️  No rows matched the filter criteria")
    # Create empty output file with header for consistency
    pd.DataFrame(columns=column_names).to_csv(OUTPUT_FILE, index=False)
    print(f"   Created empty output file: {OUTPUT_FILE}")
    sys.exit(0)

try:
    # Concatenate all filtered chunks
    if len(filtered_chunks) == 1:
        result_df = filtered_chunks[0]
    else:
        result_df = pd.concat(filtered_chunks, ignore_index=True)

    # Trim to exact target if we collected more
    if len(result_df) > TARGET_ROWS:
        result_df = result_df.head(TARGET_ROWS)
        print(f"   Trimmed from {len(result_df):,} to {TARGET_ROWS:,} rows")

    # Save to CSV
    save_start = time.time()
    result_df.to_csv(OUTPUT_FILE, index=False)
    save_time = time.time() - save_start

    # ========================================================================
    # FINAL STATISTICS
    # ========================================================================

    output_size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)

    print(f"\n" + "=" * 80)
    print("PROCESSING COMPLETE")
    print("=" * 80)
    print(f"📊 SUMMARY:")
    print(f"   Total time: {elapsed_total:.1f} seconds")
    print(f"   Chunks processed: {chunks_processed}")
    print(f"   Total rows processed: {total_processed:,}")
    print(f"   Rows collected: {len(result_df):,}")
    print(f"   Output file: {OUTPUT_FILE}")
    print(f"   Output size: {output_size_mb:.1f} MB")
    print(f"   Save time: {save_time:.1f} seconds")

    # Detailed statistics
    print(f"\n📈 DETAILED STATISTICS:")

    # Count Chinese source vs target
    source_chinese = result_df['source_company_id'].astype(str).isin(china_companies).sum()
    target_chinese = result_df['target_company_id'].astype(str).isin(china_companies).sum()
    both_chinese = (result_df['source_company_id'].astype(str).isin(china_companies) &
                    result_df['target_company_id'].astype(str).isin(china_companies)).sum()

    print(f"   Chinese source companies: {source_chinese:,}")
    print(f"   Chinese target companies: {target_chinese:,}")
    print(f"   Both Chinese: {both_chinese:,}")

    # Year distribution
    if 'start_' in result_df.columns:
        if pd.api.types.is_datetime64_any_dtype(result_df['start_'].dtype):
            result_df['year'] = result_df['start_'].dt.year
        else:
            result_df['year'] = pd.to_numeric(result_df['start_'].str[:4], errors='coerce').astype('Int64')

        year_counts = result_df['year'].value_counts().sort_index()
        print(f"\n   Year distribution:")
        for year, count in year_counts.items():
            print(f"     {year}: {count:,} rows")

    # Show sample
    print(f"\n📄 SAMPLE (first 3 rows):")
    print(result_df.head(3).to_string())

except Exception as e:
    print(f"\n❌ ERROR saving results: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print(f"\n" + "=" * 80)
print("✅ ALL DONE!")
print("=" * 80)