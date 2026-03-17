#!/usr/bin/env python3
"""
split.py - Smart data filtering for large .dta files

Purpose: Filter rows from company.dta and relation.dta where date is between
2020-01-01 and 2020-03-31 (2020 Q1).

Smart Data Plan:
1. CHUNKED PROCESSING: Read files in chunks to avoid memory overflow
2. MEMORY OPTIMIZATION: Adjust chunk size based on available RAM
3. PROGRESS MONITORING: Real-time progress and speed reporting
4. DATA SAMPLING: Estimate date distribution before full processing
5. INCREMENTAL OUTPUT: Write filtered results incrementally
6. VALIDATION: Verify filtered data meets criteria

File Sizes:
- company.dta: 2.9 GB
- relation.dta: 19 GB

Date Columns:
- company.dta: 'start_' (datetime), 'end_' (string date)
- relation.dta: 'start_' (datetime), 'end_' (string date)

We filter on 'start_' column by default.
"""

import pandas as pd
import numpy as np
from datetime import datetime
import os
import sys
import time
from pathlib import Path

# ============================================================================
# CONFIGURATION
# ============================================================================

# Date range for filtering (2020 Q1)
START_DATE = '2020-01-01'
END_DATE = '2020-03-31'

# Date column to filter on
DATE_COLUMN = 'start_'

# Chunk size: adjust based on available RAM
# 8GB RAM: 30000, 16GB RAM: 50000, 32GB+ RAM: 100000
CHUNKSIZE = 50000

# Input files
DATA_DIR = Path('data')
COMPANY_INPUT = DATA_DIR / 'company.dta'
RELATION_INPUT = DATA_DIR / 'relation.dta'

# Output files
COMPANY_OUTPUT = DATA_DIR / 'company_2020q1_filtered.dta'
RELATION_OUTPUT = DATA_DIR / 'relation_2020q1_filtered.dta'

# ============================================================================
# CORE FILTERING FUNCTIONS
# ============================================================================

def get_memory_recommendation():
    """
    Recommend chunk size based on file sizes and available memory.
    Returns recommended chunk size and memory warning.
    """
    # Simple heuristic: use smaller chunks for larger files
    if RELATION_INPUT.exists():
        try:
            file_size_mb = RELATION_INPUT.stat().st_size / (1024 * 1024)
            if file_size_mb > 15000:  # > 15GB
                return 30000, "Large file detected, using conservative chunk size"
            elif file_size_mb > 5000:  # > 5GB
                return 50000, "Medium-large file, using moderate chunk size"
            else:
                return 100000, "Smaller file, using larger chunk size"
        except:
            pass

    return CHUNKSIZE, "Using default chunk size"

def estimate_date_distribution(file_path, sample_size=100000):
    """
    Sample the file to estimate date distribution and 2020 Q1 proportion.

    Returns:
        dict with statistics or None if error
    """
    print(f"\n📊 Sampling {sample_size:,} rows from {file_path.name}...")

    try:
        reader = pd.read_stata(file_path, iterator=True)
        sample = reader.get_chunk(sample_size)
    except Exception as e:
        print(f"❌ Error sampling {file_path}: {e}")
        return None

    # Convert date column if needed
    if sample[DATE_COLUMN].dtype != 'datetime64[ns]':
        try:
            sample[DATE_COLUMN] = pd.to_datetime(sample[DATE_COLUMN])
        except Exception as e:
            print(f"⚠️  Could not convert {DATE_COLUMN} to datetime: {e}")
            return None

    # Calculate statistics
    min_date = sample[DATE_COLUMN].min()
    max_date = sample[DATE_COLUMN].max()

    # Year distribution
    sample['year'] = sample[DATE_COLUMN].dt.year
    year_counts = sample['year'].value_counts().sort_index()

    # 2020 Q1 count
    mask_2020_q1 = (sample[DATE_COLUMN] >= START_DATE) & \
                   (sample[DATE_COLUMN] <= END_DATE)
    q1_count = mask_2020_q1.sum()
    q1_percent = q1_count / len(sample) * 100 if len(sample) > 0 else 0

    print(f"   Date range: {min_date.date()} to {max_date.date()}")
    print(f"   Estimated 2020 Q1 rows: {q1_count:,} ({q1_percent:.1f}%)")

    # Show top years
    if len(year_counts) > 0:
        print(f"   Top years in sample:")
        for year, count in year_counts.head(5).items():
            percent = count / len(sample) * 100
            print(f"     {year}: {count:,} rows ({percent:.1f}%)")

    return {
        'min_date': min_date,
        'max_date': max_date,
        'q1_2020_estimate': q1_count,
        'q1_2020_percent': q1_percent,
        'sample_size': len(sample),
        'year_distribution': year_counts.to_dict()
    }

def filter_dta_by_date(input_path, output_path, chunksize=CHUNKSIZE):
    """
    Filter .dta file by date range using chunked processing.

    Returns:
        tuple (total_rows, filtered_rows, success)
    """
    print(f"\n🔍 Filtering {input_path.name}...")
    print(f"   Date range: {START_DATE} to {END_DATE}")
    print(f"   Date column: {DATE_COLUMN}")
    print(f"   Chunk size: {chunksize:,} rows")

    # Convert date strings
    start_dt = pd.to_datetime(START_DATE)
    end_dt = pd.to_datetime(END_DATE)

    # Initialize counters
    total_rows = 0
    filtered_rows = 0
    chunks_processed = 0
    first_chunk = True
    start_time = time.time()

    try:
        # Create reader with chunking
        reader = pd.read_stata(input_path, iterator=True, chunksize=chunksize)

        for chunk in reader:
            chunks_processed += 1
            total_rows += len(chunk)

            # Ensure date column is datetime
            if chunk[DATE_COLUMN].dtype != 'datetime64[ns]':
                chunk[DATE_COLUMN] = pd.to_datetime(chunk[DATE_COLUMN])

            # Filter rows in date range
            mask = (chunk[DATE_COLUMN] >= start_dt) & (chunk[DATE_COLUMN] <= end_dt)
            filtered_chunk = chunk[mask]
            filtered_rows += len(filtered_chunk)

            # Write filtered chunk to output
            if len(filtered_chunk) > 0:
                mode = 'w' if first_chunk else 'a'
                filtered_chunk.to_stata(output_path, write_index=False,
                                       version=118, mode=mode)
                first_chunk = False

            # Progress reporting every 10 chunks
            if chunks_processed % 10 == 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_rows / elapsed if elapsed > 0 else 0
                print(f"   Chunk {chunks_processed}: {total_rows:,} total, "
                      f"{filtered_rows:,} filtered ({rows_per_sec:.0f} rows/sec)")

        elapsed = time.time() - start_time

        print(f"\n✅ Filtering complete!")
        print(f"   Time: {elapsed:.1f} seconds")
        print(f"   Total rows: {total_rows:,}")
        print(f"   Filtered rows: {filtered_rows:,}")
        print(f"   Output: {output_path}")

        if total_rows > 0:
            print(f"   Speed: {total_rows/elapsed:.0f} rows/sec")

        return total_rows, filtered_rows, True

    except Exception as e:
        print(f"\n❌ Error processing {input_path.name}: {e}")
        return total_rows, filtered_rows, False

def verify_filtered_data(file_path):
    """
    Verify that filtered data meets criteria.
    """
    if not file_path.exists():
        print(f"⚠️  Output file not found: {file_path}")
        return False

    try:
        print(f"\n🔎 Verifying {file_path.name}...")
        df = pd.read_stata(file_path)

        if len(df) == 0:
            print("   File is empty (no rows matched filter)")
            return True

        # Check date column exists
        if DATE_COLUMN not in df.columns:
            print(f"❌ Date column '{DATE_COLUMN}' not found in output")
            return False

        # Convert to datetime if needed
        if df[DATE_COLUMN].dtype != 'datetime64[ns]':
            df[DATE_COLUMN] = pd.to_datetime(df[DATE_COLUMN])

        # Check all dates are in range
        min_date = df[DATE_COLUMN].min()
        max_date = df[DATE_COLUMN].max()

        in_range = (min_date >= pd.Timestamp(START_DATE)) and \
                   (max_date <= pd.Timestamp(END_DATE))

        print(f"   Rows: {len(df):,}")
        print(f"   Date range: {min_date.date()} to {max_date.date()}")
        print(f"   All dates in {START_DATE} to {END_DATE}: {in_range}")

        return in_range

    except Exception as e:
        print(f"❌ Verification error: {e}")
        return False

# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """Main execution function."""
    print("=" * 70)
    print("SPLIT.PY - Smart Data Filtering for Large .dta Files")
    print("=" * 70)
    print(f"Filtering dates: {START_DATE} to {END_DATE}")
    print(f"Date column: {DATE_COLUMN}")
    print(f"Files: company.dta ({COMPANY_INPUT.stat().st_size/(1024**3):.1f} GB), "
          f"relation.dta ({RELATION_INPUT.stat().st_size/(1024**3):.1f} GB)")

    # Check input files exist
    if not COMPANY_INPUT.exists():
        print(f"\n❌ Error: {COMPANY_INPUT} not found")
        sys.exit(1)

    if not RELATION_INPUT.exists():
        print(f"\n❌ Error: {RELATION_INPUT} not found")
        sys.exit(1)

    # Get memory recommendation
    chunk_size, mem_msg = get_memory_recommendation()
    print(f"\n💡 {mem_msg}: {chunk_size:,} rows per chunk")

    # Step 1: Estimate date distributions
    print("\n" + "=" * 60)
    print("STEP 1: ESTIMATING DATE DISTRIBUTIONS")
    print("=" * 60)

    company_stats = estimate_date_distribution(COMPANY_INPUT)
    relation_stats = estimate_date_distribution(RELATION_INPUT)

    # Calculate estimated total filtered rows
    est_company = company_stats['q1_2020_estimate'] if company_stats else 0
    est_relation = relation_stats['q1_2020_estimate'] if relation_stats else 0

    if company_stats and relation_stats:
        # Scale up from sample to full file (rough estimate)
        company_sample_pct = company_stats['sample_size'] / 20000  # Sample was 20000
        relation_sample_pct = relation_stats['sample_size'] / 20000

        est_company_full = int(est_company / company_sample_pct) if company_sample_pct > 0 else 0
        est_relation_full = int(est_relation / relation_sample_pct) if relation_sample_pct > 0 else 0

        print(f"\n📈 Estimated total filtered rows:")
        print(f"   Company: ~{est_company_full:,} rows")
        print(f"   Relation: ~{est_relation_full:,} rows")

    # Step 2: Ask for confirmation
    print("\n" + "=" * 60)
    print("STEP 2: CONFIRM PROCESSING")
    print("=" * 60)
    print("WARNING: This will process ~22GB of data")
    print("Estimated time: 30-60 minutes depending on hardware")

    response = input("\nProceed with filtering? (y/n): ").strip().lower()
    if response != 'y':
        print("Filtering cancelled.")
        sys.exit(0)

    # Step 3: Process company data
    print("\n" + "=" * 60)
    print("STEP 3: FILTERING COMPANY DATA")
    print("=" * 60)

    company_total, company_filtered, company_success = filter_dta_by_date(
        COMPANY_INPUT, COMPANY_OUTPUT, chunksize=chunk_size
    )

    # Step 4: Process relation data
    print("\n" + "=" * 60)
    print("STEP 4: FILTERING RELATION DATA")
    print("=" * 60)

    relation_total, relation_filtered, relation_success = filter_dta_by_date(
        RELATION_INPUT, RELATION_OUTPUT, chunksize=chunk_size
    )

    # Step 5: Verification
    print("\n" + "=" * 60)
    print("STEP 5: VERIFICATION")
    print("=" * 60)

    company_verified = verify_filtered_data(COMPANY_OUTPUT) if company_success else False
    relation_verified = verify_filtered_data(RELATION_OUTPUT) if relation_success else False

    # Final summary
    print("\n" + "=" * 70)
    print("FINAL SUMMARY")
    print("=" * 70)

    print(f"\n📊 COMPANY.DTA:")
    print(f"   Total rows processed: {company_total:,}")
    print(f"   Filtered rows (2020 Q1): {company_filtered:,}")
    print(f"   Output file: {COMPANY_OUTPUT}")
    print(f"   Verification: {'PASS' if company_verified else 'FAIL'}")

    print(f"\n📊 RELATION.DTA:")
    print(f"   Total rows processed: {relation_total:,}")
    print(f"   Filtered rows (2020 Q1): {relation_filtered:,}")
    print(f"   Output file: {RELATION_OUTPUT}")
    print(f"   Verification: {'PASS' if relation_verified else 'FAIL'}")

    print(f"\n💾 Total filtered data:")
    print(f"   Company + Relation: {company_filtered + relation_filtered:,} rows")

    # Check file sizes
    try:
        if COMPANY_OUTPUT.exists():
            size_mb = COMPANY_OUTPUT.stat().st_size / (1024 * 1024)
            print(f"   Company output size: {size_mb:.1f} MB")

        if RELATION_OUTPUT.exists():
            size_mb = RELATION_OUTPUT.stat().st_size / (1024 * 1024)
            print(f"   Relation output size: {size_mb:.1f} MB")
    except:
        pass

    print("\n" + "=" * 70)
    print("✅ PROCESSING COMPLETE")
    print("=" * 70)

    # Provide next steps
    print(f"\n📋 NEXT STEPS:")
    print(f"1. Load filtered data in Python:")
    print(f"   df_company = pd.read_stata('{COMPANY_OUTPUT}')")
    print(f"   df_relation = pd.read_stata('{RELATION_OUTPUT}')")
    print(f"2. Analyze the filtered data")
    print(f"3. If needed, adjust date range and rerun")

if __name__ == '__main__':
    main()