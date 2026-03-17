#!/usr/bin/env python3
"""
sample_last_rows.py - Extract the last 100,000 rows from relation.dta

Smart approach for large file (19GB):
1. Try pyreadstat for direct access with row offset (fastest)
2. Fallback to metadata + chunk skipping
3. Final fallback: full chunked reading with sliding window
"""

import pandas as pd
import numpy as np
import sys
import time
from pathlib import Path
from collections import deque
import warnings

# Try to import pyreadstat for efficient Stata file reading
try:
    import pyreadstat
    PYREADSTAT_AVAILABLE = True
except ImportError:
    PYREADSTAT_AVAILABLE = False
    pyreadstat = None

# Suppress warnings
warnings.filterwarnings('ignore')

# Configuration
INPUT_FILE = Path('data/relation.dta')
OUTPUT_FILE = Path('data/relation-sample.csv')
ROWS_TO_EXTRACT = 100000
CHUNKSIZE = 10000  # Adjust based on available RAM (reduced for memory-constrained systems)

def get_stata_metadata(input_path):
    """
    Get metadata from Stata file using pyreadstat.
    Returns (row_count, column_names) or (None, None) if failed.
    """
    if not PYREADSTAT_AVAILABLE:
        return None, None

    try:
        metadata = pyreadstat.read_dta(input_path, metadataonly=True)
        row_count = metadata.number_rows
        column_names = metadata.column_names
        return row_count, column_names
    except Exception as e:
        print(f"   Metadata read failed: {e}")
        return None, None

def get_last_rows_pyreadstat_direct(input_path, n_rows):
    """
    Directly read last n rows using pyreadstat's row_offset parameter.
    This is the most efficient method - reads only the needed rows.
    """
    if not PYREADSTAT_AVAILABLE:
        return None

    try:
        # First get total row count
        metadata = pyreadstat.read_dta(input_path, metadataonly=True)
        total_rows = metadata.number_rows

        if total_rows <= n_rows:
            print(f"   File has {total_rows:,} rows (≤ requested {n_rows:,}), reading all")
            row_offset = 0
            row_limit = total_rows
        else:
            row_offset = total_rows - n_rows
            row_limit = n_rows

        print(f"   Reading rows {row_offset:,} to {row_offset + row_limit:,} "
              f"(last {row_limit:,} rows)")

        start_time = time.time()
        df, meta = pyreadstat.read_dta(
            input_path,
            row_offset=row_offset,
            row_limit=row_limit
        )
        elapsed = time.time() - start_time

        print(f"   Read {len(df):,} rows in {elapsed:.1f} seconds "
              f"({len(df)/elapsed:.0f} rows/sec)")
        return df

    except Exception as e:
        print(f"   Direct pyreadstat read failed: {e}")
        return None

def get_last_rows_with_skip(input_path, n_rows, total_rows, chunksize=CHUNKSIZE):
    """
    Extract last n rows when total rows is known.
    Skip chunks before the starting point to reduce I/O.
    """
    print(f"   Using metadata-guided skipping")
    print(f"   Total rows: {total_rows:,}, extracting last {n_rows:,}")

    if total_rows <= n_rows:
        print(f"⚠️  File has only {total_rows:,} rows (≤ requested {n_rows:,})")
        print(f"   Reading all rows...")
        return get_last_rows_chunked(input_path, n_rows, chunksize)

    # Calculate which chunk to start from
    rows_to_skip = total_rows - n_rows
    chunks_to_skip = rows_to_skip // chunksize

    print(f"   Rows to skip: {rows_to_skip:,}")
    print(f"   Chunks to skip: {chunks_to_skip:,}")

    # We'll still keep a few extra chunks before target
    safety_margin = 2
    chunks_to_keep = (n_rows // chunksize) + safety_margin
    recent_chunks = deque(maxlen=chunks_to_keep)

    chunks_processed = 0
    rows_processed = 0
    start_time = time.time()

    try:
        reader = pd.read_stata(input_path, iterator=True, chunksize=chunksize)

        # Skip initial chunks
        skip_start_time = time.time()
        for i in range(chunks_to_skip):
            try:
                chunk = next(reader)
                chunks_processed += 1
                rows_processed += len(chunk)

                if (i + 1) % 20 == 0:
                    elapsed = time.time() - skip_start_time
                    rows_per_sec = rows_processed / elapsed if elapsed > 0 else 0
                    print(f"   Skipped chunk {i+1}: {rows_processed:,} rows "
                          f"({rows_per_sec:.0f} rows/sec)")
            except StopIteration:
                print(f"⚠️  File ended while skipping chunks")
                break

        skip_elapsed = time.time() - skip_start_time
        print(f"   Finished skipping in {skip_elapsed:.1f}s")

        print(f"   Now reading relevant chunks...")
        read_start_time = time.time()

        # Read remaining chunks, keeping only recent ones
        for chunk in reader:
            chunks_processed += 1
            rows_processed += len(chunk)
            recent_chunks.append(chunk)

            if chunks_processed % 10 == 0:
                elapsed = time.time() - read_start_time
                rows_per_sec = rows_processed / elapsed if elapsed > 0 else 0
                print(f"   Chunk {chunks_processed}: {rows_processed:,} rows "
                      f"({rows_per_sec:.0f} rows/sec)")

        total_elapsed = time.time() - start_time
        print(f"\n✅ Finished reading {rows_processed:,} rows")
        print(f"   Total time: {total_elapsed:.1f} seconds")

        # Concatenate and extract last n rows
        if len(recent_chunks) == 0:
            return pd.DataFrame()

        recent_data = pd.concat(recent_chunks, ignore_index=True)
        last_n_rows = recent_data.tail(n_rows)
        print(f"   Extracted last {len(last_n_rows):,} rows")

        return last_n_rows

    except Exception as e:
        print(f"❌ Error reading with skip: {e}")
        # Fallback to basic chunked reading
        print(f"   Falling back to basic chunked reading")
        return get_last_rows_chunked(input_path, n_rows, chunksize)

def get_last_rows_chunked(input_path, n_rows, chunksize=CHUNKSIZE):
    """
    Basic chunked reading without metadata.
    Reads entire file, keeps sliding window of recent chunks.
    """
    print(f"   Using basic chunked reading")
    print(f"   Chunk size: {chunksize:,} rows")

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

            if chunks_processed % 10 == 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_rows / elapsed if elapsed > 0 else 0
                print(f"   Chunk {chunks_processed}: {total_rows:,} rows "
                      f"({rows_per_sec:.0f} rows/sec)")

        elapsed = time.time() - start_time
        print(f"\n✅ Finished reading {total_rows:,} total rows")
        print(f"   Time: {elapsed:.1f} seconds")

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
        print(f"❌ Error in chunked reading: {e}")
        raise

def get_last_rows_optimized(input_path, n_rows, chunksize=CHUNKSIZE):
    """
    Main dispatcher: try various methods in order of efficiency.
    """
    print(f"📊 Extracting last {n_rows:,} rows from {input_path.name}")

    # Method 1: Direct pyreadstat with offset (fastest)
    if PYREADSTAT_AVAILABLE:
        print(f"   Attempting direct pyreadstat read...")
        result = get_last_rows_pyreadstat_direct(input_path, n_rows)
        if result is not None:
            print(f"   ✓ Success with direct pyreadstat read")
            return result
        print(f"   Direct read failed, trying metadata...")

    # Method 2: Metadata-guided skipping
    row_count, _ = get_stata_metadata(input_path)
    if row_count is not None:
        print(f"   ✓ Using metadata (total rows: {row_count:,})")
        return get_last_rows_with_skip(input_path, n_rows, row_count, chunksize)

    # Method 3: Basic chunked reading (fallback)
    print(f"   No metadata available, using basic chunked reading")
    return get_last_rows_chunked(input_path, n_rows, chunksize)

def main():
    """Main execution function."""
    print("=" * 70)
    print("SAMPLE LAST ROWS - Extract last 100k rows from relation.dta")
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

    if PYREADSTAT_AVAILABLE:
        print(f"✅ pyreadstat available for efficient reading")
    else:
        print(f"⚠️  pyreadstat not installed (pip install pyreadstat)")
        print(f"   Installation recommended for much faster processing")

    # Adjust chunk size based on file size and memory constraints
    chunksize = CHUNKSIZE
    if file_size_gb > 10:
        # Large file, use smaller chunks for memory-constrained systems
        chunksize = 5000
        print(f"   Large file detected, using smaller chunk size for low memory: {chunksize:,}")

    # Ask for confirmation
    print("\n" + "=" * 60)
    print("CONFIRM PROCESSING")
    print("=" * 60)
    print(f"File size: {file_size_gb:.1f} GB")
    print(f"Method: {'pyreadstat direct read' if PYREADSTAT_AVAILABLE else 'chunked reading'}")

    response = input("\nProceed? (y/n): ").strip().lower()
    if response != 'y':
        print("Processing cancelled.")
        sys.exit(0)

    # Extract last rows
    print("\n" + "=" * 60)
    print("EXTRACTING DATA")
    print("=" * 60)

    start_time = time.time()

    try:
        last_rows = get_last_rows_optimized(INPUT_FILE, ROWS_TO_EXTRACT, chunksize)

        if len(last_rows) == 0:
            print("❌ No data extracted")
            sys.exit(1)

        # Save to CSV
        print(f"\n💾 Saving to {OUTPUT_FILE}...")
        save_start = time.time()
        last_rows.to_csv(OUTPUT_FILE, index=False)
        save_elapsed = time.time() - save_start

        # Report
        total_elapsed = time.time() - start_time
        output_size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)

        print(f"\n✅ Success!")
        print(f"   Extracted rows: {len(last_rows):,}")
        print(f"   Output size: {output_size_mb:.1f} MB")
        print(f"   Save time: {save_elapsed:.1f} seconds")
        print(f"   Total time: {total_elapsed:.1f} seconds")

        # Show sample info
        print(f"\n📋 Sample info:")
        print(f"   Shape: {last_rows.shape}")
        print(f"   Columns: {len(last_rows.columns)}")
        print(f"   First 5 column names: {', '.join(last_rows.columns[:5])}")

        # Show date columns if present
        date_cols = [c for c in last_rows.columns if 'date' in c.lower() or c in ['start_', 'end_']]
        for col in date_cols[:2]:
            if col in last_rows.columns:
                try:
                    if last_rows[col].dtype != 'datetime64[ns]':
                        last_rows[col] = pd.to_datetime(last_rows[col])
                    print(f"   {col} range: {last_rows[col].min()} to {last_rows[col].max()}")
                except:
                    pass

        print(f"\nFirst 3 rows:")
        print(last_rows.head(3).to_string())

    except Exception as e:
        print(f"\n❌ Error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

    print("\n" + "=" * 70)
    print("PROCESSING COMPLETE")
    print("=" * 70)

    if not PYREADSTAT_AVAILABLE:
        print(f"\n💡 For MUCH faster processing, install pyreadstat:")
        print(f"   pip install pyreadstat")

if __name__ == '__main__':
    main()