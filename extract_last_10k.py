#!/usr/bin/env python3
"""
extract_last_10k.py - Extract the last 10,000 rows from relation.dta
Memory-optimized version for systems with limited RAM.

Strategy:
1. Use pyreadstat to read only the last 10k rows directly (most efficient)
2. If pyreadstat fails, use pandas with tiny chunks (1k rows per chunk)
3. Auto-confirm, no interactive prompts
4. Minimal memory footprint
"""

import pandas as pd
import numpy as np
import sys
import time
import warnings
from pathlib import Path

# Suppress warnings
warnings.filterwarnings('ignore')

# Configuration
INPUT_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation-sample.csv')
ROWS_TO_EXTRACT = 10000          # Only 10k rows as requested
CHUNKSIZE = 1000                # Tiny chunks for low memory systems

def get_last_rows_pyreadstat_direct(input_path, n_rows):
    """
    Directly read last n rows using pyreadstat's row_offset parameter.
    This is the most efficient method - reads only the needed rows.
    Returns DataFrame or None if failed.
    """
    try:
        import pyreadstat

        print(f"🔍 Getting metadata with pyreadstat...")
        metadata = pyreadstat.read_dta(input_path, metadataonly=True)
        total_rows = metadata.number_rows

        if total_rows <= n_rows:
            print(f"   File has {total_rows:,} rows (≤ requested {n_rows:,}), reading all")
            row_offset = 0
            row_limit = total_rows
        else:
            row_offset = total_rows - n_rows
            row_limit = n_rows

        print(f"   Reading rows {row_offset:,} to {row_offset + row_limit:,}")
        print(f"   (last {row_limit:,} rows of {total_rows:,} total)")

        start_time = time.time()
        df, meta = pyreadstat.read_dta(
            input_path,
            row_offset=row_offset,
            row_limit=row_limit
        )
        elapsed = time.time() - start_time

        print(f"✅ Read {len(df):,} rows in {elapsed:.1f} seconds")
        print(f"   Memory usage: ~{df.memory_usage(deep=True).sum() / (1024*1024):.1f} MB")
        return df

    except ImportError:
        print("❌ pyreadstat not installed")
        return None
    except Exception as e:
        print(f"❌ pyreadstat direct read failed: {e}")
        return None

def get_last_rows_pandas_chunked(input_path, n_rows, chunksize=CHUNKSIZE):
    """
    Fallback method using pandas chunked reading.
    Reads entire file but keeps only recent chunks in memory.
    """
    print(f"📖 Using pandas chunked reading (chunk size: {chunksize:,})")
    print(f"   Warning: This will read the entire 19GB file")
    print(f"   Estimated time: 30-60 minutes")

    from collections import deque

    # Calculate how many chunks we need to keep
    chunks_to_keep = (n_rows // chunksize) + 2
    print(f"   Keeping last {chunks_to_keep} chunks in memory")

    recent_chunks = deque(maxlen=chunks_to_keep)
    total_rows = 0
    chunks_processed = 0
    start_time = time.time()

    try:
        reader = pd.read_stata(input_path, iterator=True, chunksize=chunksize)

        for chunk in reader:
            chunks_processed += 1
            total_rows += len(chunk)
            recent_chunks.append(chunk)

            # Progress every 20 chunks
            if chunks_processed % 20 == 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_rows / elapsed if elapsed > 0 else 0
                mb_per_sec = (total_rows * 1000) / (elapsed * 1024*1024)  # rough estimate
                print(f"   Chunk {chunks_processed}: {total_rows:,} rows, "
                      f"{rows_per_sec:.0f} rows/sec, ~{mb_per_sec:.1f} MB/sec")

        elapsed = time.time() - start_time
        print(f"\n✅ Finished reading {total_rows:,} total rows")
        print(f"   Time: {elapsed:.1f} seconds ({total_rows/elapsed:.0f} rows/sec)")

        if total_rows <= n_rows:
            print(f"⚠️  File has only {total_rows:,} rows (≤ requested {n_rows:,})")
            if len(recent_chunks) == 0:
                return pd.DataFrame()
            return pd.concat(recent_chunks, ignore_index=True)

        recent_data = pd.concat(recent_chunks, ignore_index=True)
        last_n_rows = recent_data.tail(n_rows)
        print(f"   Extracted last {len(last_n_rows):,} rows")

        return last_n_rows

    except Exception as e:
        print(f"❌ Error in pandas chunked reading: {e}")
        raise

def main():
    """Main execution function."""
    print("=" * 70)
    print("EXTRACT LAST 10K ROWS - Memory Optimized")
    print("=" * 70)

    # Check input file exists
    if not INPUT_FILE.exists():
        print(f"❌ Error: {INPUT_FILE} not found")
        sys.exit(1)

    # Get file info
    file_size_gb = INPUT_FILE.stat().st_size / (1024 ** 3)
    print(f"Input file: {INPUT_FILE.name} ({file_size_gb:.1f} GB)")
    print(f"Output file: {OUTPUT_FILE}")
    print(f"Rows to extract: {ROWS_TO_EXTRACT:,}")
    print(f"Memory optimization: Small chunks ({CHUNKSIZE:,} rows)")

    # Check available disk space for output
    free_space_gb = 93  # From earlier df -h output showing 93Gi available
    print(f"Available disk space: ~{free_space_gb} GB")

    # Auto-confirm (no user prompt)
    print("\n" + "=" * 60)
    print("STARTING PROCESSING (auto-confirmed)")
    print("=" * 60)

    start_time = time.time()

    try:
        # Try pyreadstat first (most efficient)
        print("\n🔄 Attempting pyreadstat direct read...")
        df = get_last_rows_pyreadstat_direct(INPUT_FILE, ROWS_TO_EXTRACT)

        # Fallback to pandas if pyreadstat failed
        if df is None:
            print("\n🔄 Falling back to pandas chunked reading...")
            df = get_last_rows_pandas_chunked(INPUT_FILE, ROWS_TO_EXTRACT, CHUNKSIZE)

        if len(df) == 0:
            print("❌ No data extracted")
            sys.exit(1)

        # Save to CSV
        print(f"\n💾 Saving to {OUTPUT_FILE}...")
        save_start = time.time()
        df.to_csv(OUTPUT_FILE, index=False)
        save_elapsed = time.time() - save_start

        # Report
        total_elapsed = time.time() - start_time
        output_size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)

        print(f"\n✅ SUCCESS!")
        print(f"   Extracted rows: {len(df):,}")
        print(f"   Output size: {output_size_mb:.1f} MB")
        print(f"   Save time: {save_elapsed:.1f} seconds")
        print(f"   Total time: {total_elapsed:.1f} seconds")

        # Show sample info
        print(f"\n📋 SAMPLE INFO:")
        print(f"   Shape: {df.shape}")
        print(f"   Columns: {len(df.columns)}")
        print(f"   Memory usage: ~{df.memory_usage(deep=True).sum() / (1024*1024):.1f} MB")

        # Show first few column names
        if len(df.columns) > 0:
            print(f"   First 5 columns: {', '.join(df.columns[:5])}")

        # Show date columns if present
        date_cols = [c for c in df.columns if 'date' in c.lower() or c in ['start_', 'end_']]
        for col in date_cols[:2]:
            if col in df.columns:
                try:
                    if df[col].dtype != 'datetime64[ns]':
                        df[col] = pd.to_datetime(df[col])
                    print(f"   {col} range: {df[col].min()} to {df[col].max()}")
                except:
                    pass

        # Show first 2 rows
        print(f"\n📄 FIRST 2 ROWS:")
        print(df.head(2).to_string())

    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    print("\n" + "=" * 70)
    print("PROCESSING COMPLETE")
    print("=" * 70)

    # Installation suggestion if pyreadstat wasn't available
    try:
        import pyreadstat
    except ImportError:
        print(f"\n💡 INSTALLATION TIP:")
        print(f"   For MUCH faster processing, install pyreadstat:")
        print(f"   pip install pyreadstat")
        print(f"   This would read only 10k rows instead of the entire 19GB file!")

if __name__ == '__main__':
    main()