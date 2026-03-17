#!/usr/bin/env python3
"""
Filter company.dta to extract rows from China (country='CN' or home_region='CN').
Uses chunked reading to handle large files.
Outputs to CSV format.
"""

import pandas as pd
import numpy as np
import os
import sys
from pathlib import Path
import time

def filter_china_rows(input_path, output_path, chunksize=50000, verbose=True):
    """
    Filter a large .dta file for China-related rows using chunked reading.

    Parameters:
    -----------
    input_path : str or Path
        Path to input .dta file
    output_path : str or Path
        Path to output CSV file
    chunksize : int
        Number of rows per chunk (adjust based on memory)
    verbose : bool
        Whether to print progress messages

    Returns:
    --------
    tuple: (total_rows, filtered_rows, output_path)
    """
    if verbose:
        print(f"\nFiltering {input_path} for China rows")
        print(f"Output: {output_path}")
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

        # Filter rows where country == 'CN' or home_region == 'CN'
        # Convert to string and strip whitespace for safety
        country_col = chunk.get('country')
        home_region_col = chunk.get('home_region')

        if country_col is None or home_region_col is None:
            print(f"Warning: 'country' or 'home_region' column not found in chunk {i}")
            continue

        # Create mask for China rows
        # Use str.strip() and handle NaN/None
        mask = (
            country_col.fillna('').astype(str).str.strip().str.upper().eq('CN') |
            home_region_col.fillna('').astype(str).str.strip().str.upper().eq('CN')
        )

        filtered_chunk = chunk[mask]
        filtered_rows += len(filtered_chunk)

        # Write filtered chunk to CSV
        if len(filtered_chunk) > 0:
            mode = 'w' if first_chunk else 'a'
            header = first_chunk

            try:
                filtered_chunk.to_csv(output_path, mode=mode, header=header, index=False)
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
        print(f"China rows: {filtered_rows:,}")
        print(f"Filtered data saved to: {output_path}")
        if total_rows > 0:
            print(f"Processing speed: {total_rows/elapsed:.0f} rows/sec")

    return (total_rows, filtered_rows, output_path)


def explore_country_values(input_path, sample_size=100000, verbose=True):
    """
    Explore unique country and home_region values to understand data.

    Returns:
    --------
    dict: Statistics about country/home_region distribution
    """
    if verbose:
        print(f"\nSampling {sample_size:,} rows from {input_path}...")

    try:
        reader = pd.read_stata(input_path, iterator=True)
        sample = reader.get_chunk(sample_size)
    except Exception as e:
        print(f"Error sampling {input_path}: {e}")
        return None

    # Get unique values for country and home_region
    country_vals = sample['country'].fillna('').astype(str).str.strip().unique()
    home_region_vals = sample['home_region'].fillna('').astype(str).str.strip().unique()

    # Count China-related values (case-insensitive)
    china_country = sample['country'].fillna('').astype(str).str.strip().str.upper()
    china_home_region = sample['home_region'].fillna('').astype(str).str.strip().str.upper()

    china_country_counts = china_country[china_country == 'CN'].value_counts()
    china_home_region_counts = china_home_region[china_home_region == 'CN'].value_counts()

    # Also look for other possible China representations
    china_patterns = ['CN', 'CHINA', 'CHN', 'CNH', 'ZHO', 'ZHONG', '中国']
    china_counts = {}
    for pattern in china_patterns:
        country_matches = china_country[china_country.str.contains(pattern, case=False, na=False)]
        home_region_matches = china_home_region[china_home_region.str.contains(pattern, case=False, na=False)]
        china_counts[pattern] = {
            'country': len(country_matches),
            'home_region': len(home_region_matches)
        }

    if verbose:
        print(f"\nUnique country values (first 20): {sorted(country_vals[:20])}")
        print(f"\nUnique home_region values (first 20): {sorted(home_region_vals[:20])}")

        print(f"\nChina-related counts in sample:")
        for pattern, counts in china_counts.items():
            if counts['country'] > 0 or counts['home_region'] > 0:
                print(f"  Pattern '{pattern}': country={counts['country']}, home_region={counts['home_region']}")

        print(f"\nTotal rows in sample: {len(sample):,}")
        print(f"Rows with country='CN': {china_counts.get('CN', {}).get('country', 0):,}")
        print(f"Rows with home_region='CN': {china_counts.get('CN', {}).get('home_region', 0):,}")

    return {
        'country_values': country_vals,
        'home_region_values': home_region_vals,
        'china_counts': china_counts,
        'sample_size': len(sample)
    }


def main():
    """Main execution function."""
    print("=" * 70)
    print("DTA China Filter: Extract rows from China")
    print("=" * 70)

    # Configuration
    CHUNKSIZE = 50000  # Adjust based on available memory

    # File paths
    data_dir = Path('data')
    company_input = data_dir / 'company.dta'

    # Output path
    company_output = data_dir / 'company-china.csv'

    # Check input file exists
    if not company_input.exists():
        print(f"Error: {company_input} not found")
        sys.exit(1)

    # Step 1: Explore country values to confirm filtering strategy
    print("\n" + "=" * 60)
    print("STEP 1: Exploring Country/Region Values")
    print("=" * 60)

    stats = explore_country_values(company_input, sample_size=100000)

    if stats:
        cn_country = stats['china_counts'].get('CN', {}).get('country', 0)
        cn_home_region = stats['china_counts'].get('CN', {}).get('home_region', 0)
        print(f"\nBased on sample, expecting ~{cn_country + cn_home_region} China rows")

    # Ask for confirmation before processing large file
    print("\n" + "=" * 60)
    print(f"WARNING: This will process a large file (2.9GB)")
    print(f"Output will be saved to: {company_output}")
    print("=" * 60)

    # Auto-confirm since running in non-interactive environment
    response = 'y'
    print("\nProceed with filtering? (y/n): y (auto-confirmed)")

    # Step 2: Filter company data for China rows
    print("\n" + "=" * 60)
    print("STEP 2: Filtering Company Data for China Rows")
    print("=" * 60)

    result = filter_china_rows(
        company_input, company_output,
        chunksize=CHUNKSIZE
    )

    # Summary
    print("\n" + "=" * 70)
    print("FILTERING COMPLETE - SUMMARY")
    print("=" * 70)

    if result[2]:
        print(f"\nCompany data:")
        print(f"  Total processed: {result[0]:,} rows")
        print(f"  China rows: {result[1]:,}")
        print(f"  Output: {result[2]}")

        # Verify results
        print("\n" + "=" * 60)
        print("Verification")
        print("=" * 60)

        if company_output.exists():
            try:
                df_check = pd.read_csv(company_output)
                print(f"\n{company_output.name}:")
                print(f"  Rows: {len(df_check):,}")

                # Check country/home_region distribution
                if 'country' in df_check.columns:
                    cn_count = (df_check['country'].fillna('').astype(str).str.strip().str.upper() == 'CN').sum()
                    print(f"  Rows with country='CN': {cn_count:,}")

                if 'home_region' in df_check.columns:
                    cn_hr = (df_check['home_region'].fillna('').astype(str).str.strip().str.upper() == 'CN').sum()
                    print(f"  Rows with home_region='CN': {cn_hr:,}")

            except Exception as e:
                print(f"\nWarning: Could not verify {company_output}: {e}")
        else:
            print(f"\nWarning: {company_output} not created")

    print("\nDone!")


if __name__ == '__main__':
    main()