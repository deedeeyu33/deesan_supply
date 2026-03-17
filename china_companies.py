#!/usr/bin/env python3
"""
china_companies.py - Create a set of Chinese company IDs from company-china.csv
Usage:
    import china_companies
    china_companies.china_companies  # Set of company IDs
    china_companies.count  # Number of unique companies
"""

import pandas as pd
from pathlib import Path

# Configuration
INPUT_FILE = Path('data/company-china.csv')
COMPANY_ID_COLUMN = 'company_id'

def load_china_companies():
    """Load Chinese company IDs from CSV file and return as set."""
    print(f"Loading Chinese company IDs from {INPUT_FILE}...")

    if not INPUT_FILE.exists():
        raise FileNotFoundError(f"File not found: {INPUT_FILE}")

    # Read only the company_id column (memory efficient)
    df = pd.read_csv(
        INPUT_FILE,
        usecols=[COMPANY_ID_COLUMN],
        dtype={COMPANY_ID_COLUMN: str}
    )

    # Convert to set (removes duplicates)
    company_set = set(df[COMPANY_ID_COLUMN].dropna().astype(str).tolist())

    print(f"Loaded {len(df):,} rows, {len(company_set):,} unique company IDs")
    return company_set

# Load the set when module is imported
china_companies = load_china_companies()
count = len(china_companies)

if __name__ == '__main__':
    # When run as script, print statistics
    print("=" * 60)
    print("CHINESE COMPANY IDS")
    print("=" * 60)
    print(f"Input file: {INPUT_FILE}")
    print(f"Total rows in file: {sum(1 for _ in open(INPUT_FILE)):,}")
    print(f"Unique company IDs: {count:,}")

    # Show sample
    if count > 0:
        print(f"\nSample IDs (first 10):")
        sample = sorted(china_companies)[:10]
        for i, company_id in enumerate(sample, 1):
            print(f"  {i:3d}. {company_id}")

    print(f"\nSet 'china_companies' is ready for use:")
    print(f"  >>> import china_companies")
    print(f"  >>> '100021687' in china_companies.china_companies")
    print(f"  Result: {'100021687' in china_companies}")

    # Save to text file for other uses
    output_file = Path('data/china_company_ids.txt')
    try:
        with open(output_file, 'w') as f:
            for company_id in sorted(china_companies):
                f.write(f"{company_id}\n")
        print(f"\n💾 IDs saved to: {output_file}")
    except Exception as e:
        print(f"⚠️  Could not save to file: {e}")