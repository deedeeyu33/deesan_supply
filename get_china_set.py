#!/usr/bin/env python3
"""
get_china_set.py - Read company-china.csv using pyreadstat (or pandas fallback),
extract company_id column, convert to python set called china_companies,
print the number of companies.
"""

import sys
from pathlib import Path

INPUT_FILE = Path('data/company-china.csv')
COMPANY_ID_COLUMN = 'company_id'

print(f"Reading {INPUT_FILE}...")

# Try pyreadstat first (for .dta files)
try:
    import pyreadstat

    if INPUT_FILE.suffix.lower() == '.dta':
        print("Using pyreadstat for .dta file")
        # Read only the company_id column
        df, meta = pyreadstat.read_dta(INPUT_FILE, usecols=[COMPANY_ID_COLUMN])
    else:
        # Not a .dta file, fall back to pandas
        raise ImportError("Not a .dta file, using pandas")

except (ImportError, Exception):
    # pyreadstat failed, use pandas
    print("Using pandas for CSV file")
    import pandas as pd
    df = pd.read_csv(INPUT_FILE, usecols=[COMPANY_ID_COLUMN], dtype={COMPANY_ID_COLUMN: str})

# Extract company_id column and convert to set
china_companies = set(df[COMPANY_ID_COLUMN].dropna().astype(str).tolist())

# Print number of companies
print(f"\nNumber of unique Chinese companies: {len(china_companies):,}")

# Optional: Print first few IDs
if len(china_companies) > 0:
    print("First 10 company IDs:", sorted(list(china_companies))[:10])

# The set 'china_companies' is now available for use
print(f"\nSet 'china_companies' created with {len(china_companies):,} unique IDs.")

# Example usage
if len(china_companies) > 0:
    test_id = '100021687'
    print(f"Example: '{test_id}' in china_companies: {test_id in china_companies}")