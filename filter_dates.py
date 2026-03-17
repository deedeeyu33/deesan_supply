#!/usr/bin/env python3
"""
Filter large .dta files by date range (2020-01-01 to 2020-03-31).
Uses chunked reading to handle files larger than available memory.
"""

import pandas as pd
import numpy as np
from datetime import datetime
import os
import sys
from pathlib import Path
import time

def filter_large_dta(input_path, output_path, date_column='start_',
                     start_date='2020-01-01', end_date='2020-03-31',
                     chunksize=50000, verbose=True):
    """
    Filter a large .dta file by date range using chunked reading.

    Parameters:
    -----------
    input_path : str or Path
        Path to input .dta file
    output_path : str or Path
        Path to output filtered file
    date_column : str
        Name of date column to filter on (default: 'start_')
    start_date, end_date : str
        Date range boundaries (inclusive)
    chunksize : int
        Number of rows per chunk (adjust based on memory)
    verbose : bool
        Whether to print progress messages

    Returns:
    --------
    tuple: (total_rows, filtered_rows, output_path)
    """
    # Convert date strings to datetime objects
    start_dt = pd.to_datetime(start_date)
    end_dt = pd.to_datetime(end_date)

    if verbose:
        print(f"\nFiltering {input_path}")
        print(f"Date range: {start_date} to {end_date}")
        print(f"Date column: {date_column}")
        print(f"Chunk size: {chunksize:,} rows")

    # Initialize
    first_chunk = True
    total_rows = 0
    filtered_rows = 0
    start_time = time.time()

    # Read file in chunks
    try:
        reader = pd.read_stata(input_path, iterator=True, chunksize=chunksize)
    except Exception as e:
        print(f"Error opening {input_path}: {e}")
        return (0, 0, None)

    for i, chunk in enumerate(reader):
        total_rows += len(chunk)

        # Ensure date column is datetime
        if chunk[date_column].dtype != 'datetime64[ns]':
            try:
                chunk[date_column] = pd.to_datetime(chunk[date_column])
            except Exception as e:
                print(f"Warning: Could not convert {date_column} to datetime: {e}")
                continue

        # Filter rows within date range
        mask = (chunk[date_column] >= start_dt) & (chunk[date_column] <= end_dt)
        filtered_chunk = chunk[mask]
        filtered_rows += len(filtered_chunk)

        # Write filtered chunk to output
        if len(filtered_chunk) > 0:
            mode = 'w' if first_chunk else 'a'
            header = first_chunk

            try:
                filtered_chunk.to_stata(output_path, write_index=False,
                                       version=118, mode=mode)
                first_chunk = False
            except Exception as e:
                print(f"Error writing chunk {i}: {e}")
                return (total_rows, filtered_rows, None)

        # Progress reporting
        if verbose and (i + 1) % 10 == 0:
            elapsed = time.time() - start_time
            rows_per_sec = total_rows / elapsed if elapsed > 0 else 0
            print(f"Chunk {i+1}: {total_rows:,} total, {filtered_rows:,} filtered "
                  f"({rows_per_sec:.0f} rows/sec)")

    elapsed = time.time() - start_time

    if verbose:
        print(f"\nComplete! Elapsed: {elapsed:.1f} seconds")
        print(f"Total rows processed: {total_rows:,}")
        print(f"Rows in date range: {filtered_rows:,}")
        print(f"Filtered data saved to: {output_path}")
        if total_rows > 0:
            print(f"Processing speed: {total_rows/elapsed:.0f} rows/sec")

    return (total_rows, filtered_rows, output_path)

def estimate_date_distribution(input_path, date_column='start_',
                              sample_size=100000, verbose=True):
    """
    Estimate the distribution of dates to optimize filtering strategy.

    Returns:
    --------
    dict: Statistics about date distribution
    """
    if verbose:
        print(f"\nSampling {sample_size:,} rows from {input_path}...")

    try:
        reader = pd.read_stata(input_path, iterator=True)
        sample = reader.get_chunk(sample_size)
    except Exception as e:
        print(f"Error sampling {input_path}: {e}")
        return None

    if sample[date_column].dtype != 'datetime64[ns]':
        try:
            sample[date_column] = pd.to_datetime(sample[date_column])
        except Exception as e:
            print(f"Warning: Could not convert {date_column} to datetime: {e}")
            return None

    # Basic statistics
    min_date = sample[date_column].min()
    max_date = sample[date_column].max()
    date_counts = sample[date_column].dt.year.value_counts().sort_index()

    # Estimate 2020 Q1 proportion
    mask_2020_q1 = (sample[date_column] >= '2020-01-01') & \
                   (sample[date_column] <= '2020-03-31')
    q1_count = mask_2020_q1.sum()
    q1_percent = q1_count / len(sample) * 100 if len(sample) > 0 else 0

    if verbose:
        print(f"Date range in sample: {min_date} to {max_date}")
        print("\nYear distribution in sample:")
        for year, count in date_counts.items():
            print(f"  {year}: {count:,} rows ({count/len(sample)*100:.1f}%)")

        print(f"\nEstimated 2020 Q1 rows: {q1_count:,} ({q1_percent:.1f}%)")

    return {
        'min_date': min_date,
        'max_date': max_date,
        'q1_2020_estimate': q1_count,
        'q1_2020_percent': q1_percent,
        'sample_size': len(sample)
    }

def main():
    """Main execution function."""
    print("=" * 70)
    print("DTA Date Filter: 2020 Q1 (January - March)")
    print("=" * 70)

    # Configuration
    START_DATE = '2020-01-01'
    END_DATE = '2020-03-31'
    DATE_COLUMN = 'start_'  # Column to filter on

    # Adjust chunk size based on available memory
    # Recommended: 30000 for 8GB RAM, 50000 for 16GB, 100000 for 32GB+
    CHUNKSIZE = 50000

    # File paths
    data_dir = Path('data')
    company_input = data_dir / 'company.dta'
    relation_input = data_dir / 'relation.dta'

    # Output paths
    company_output = data_dir / 'company_2020q1.dta'
    relation_output = data_dir / 'relation_2020q1.dta'

    # Check input files exist
    if not company_input.exists():
        print(f"Error: {company_input} not found")
        sys.exit(1)

    if not relation_input.exists():
        print(f"Error: {relation_input} not found")
        sys.exit(1)

    # Step 1: Estimate date distributions
    print("\n" + "=" * 60)
    print("STEP 1: Estimating Date Distributions")
    print("=" * 60)

    company_stats = estimate_date_distribution(company_input, DATE_COLUMN)
    if company_stats:
        print(f"\nCompany data: {company_stats['q1_2020_estimate']:,} "
              f"estimated rows ({company_stats['q1_2020_percent']:.1f}%)")

    print("\n" + "-" * 40)

    relation_stats = estimate_date_distribution(relation_input, DATE_COLUMN)
    if relation_stats:
        print(f"\nRelation data: {relation_stats['q1_2020_estimate']:,} "
              f"estimated rows ({relation_stats['q1_2020_percent']:.1f}%)")

    # Ask for confirmation before processing large files
    print("\n" + "=" * 60)
    print("WARNING: This will process large files (2.9GB + 19GB)")
    print("Estimated processing time: 30-60 minutes")
    print("=" * 60)

    response = input("\nProceed with filtering? (y/n): ").strip().lower()
    if response != 'y':
        print("Filtering cancelled.")
        sys.exit(0)

    # Step 2: Filter company data
    print("\n" + "=" * 60)
    print("STEP 2: Filtering Company Data (2.9 GB)")
    print("=" * 60)

    company_result = filter_large_dta(
        company_input, company_output,
        date_column=DATE_COLUMN,
        start_date=START_DATE, end_date=END_DATE,
        chunksize=CHUNKSIZE
    )

    # Step 3: Filter relation data
    print("\n" + "=" * 60)
    print("STEP 3: Filtering Relation Data (19 GB)")
    print("=" * 60)

    relation_result = filter_large_dta(
        relation_input, relation_output,
        date_column=DATE_COLUMN,
        start_date=START_DATE, end_date=END_DATE,
        chunksize=CHUNKSIZE
    )

    # Summary
    print("\n" + "=" * 70)
    print("FILTERING COMPLETE - SUMMARY")
    print("=" * 70)

    if company_result[2]:
        print(f"\nCompany data:")
        print(f"  Total processed: {company_result[0]:,} rows")
        print(f"  2020 Q1 rows: {company_result[1]:,}")
        print(f"  Output: {company_result[2]}")

    if relation_result[2]:
        print(f"\nRelation data:")
        print(f"  Total processed: {relation_result[0]:,} rows")
        print(f"  2020 Q1 rows: {relation_result[1]:,}")
        print(f"  Output: {relation_result[2]}")

    # Verify results
    print("\n" + "=" * 60)
    print("Verification")
    print("=" * 60)

    for output_file in [company_output, relation_output]:
        if output_file.exists():
            try:
                df_check = pd.read_stata(output_file)
                date_min = df_check[DATE_COLUMN].min()
                date_max = df_check[DATE_COLUMN].max()
                print(f"\n{output_file.name}:")
                print(f"  Rows: {len(df_check):,}")
                print(f"  Date range: {date_min} to {date_max}")
                print(f"  All dates in 2020 Q1: {date_min >= pd.Timestamp(START_DATE) and date_max <= pd.Timestamp(END_DATE)}")
            except Exception as e:
                print(f"\nWarning: Could not verify {output_file}: {e}")
        else:
            print(f"\nWarning: {output_file} not created")

    print("\nDone!")

if __name__ == '__main__':
    main()