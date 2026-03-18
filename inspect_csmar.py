import pyreadstat
import pandas as pd
import numpy as np

def inspect_csmar_data():
    """
    Inspect csmar_firm_data_raw.dta file.
    Shows:
    1. column names
    2. data types
    3. first 5 rows
    4. number of rows
    5. number of unique firm identifiers
    6. min/max of year variable
    """
    file_path = "data/csmar_firm_data_raw.dta"

    print(f"Inspecting {file_path}")
    print("=" * 60)

    # Step 1: Read metadata first
    try:
        _, meta = pyreadstat.read_dta(file_path, metadataonly=True)
    except Exception as e:
        print(f"Error reading file: {e}")
        return

    # 1. Column names
    print("\n1. Column names:")
    for i, col in enumerate(meta.column_names, 1):
        print(f"   {i:3d}. {col}")

    # Step 2: Read first chunk to get data types and sample
    print(f"\n2. Reading data (first 10,000 rows for inspection)...")

    try:
        # Read first 10,000 rows to get data types and sample
        df_sample, meta = pyreadstat.read_dta(file_path, row_limit=10000)
    except Exception as e:
        print(f"Error reading sample data: {e}")
        return

    # 2. Data types
    print("\n2. Data types (from sample):")
    for col in df_sample.columns:
        dtype = df_sample[col].dtype
        print(f"   {col}: {dtype}")

    # 3. First 5 rows
    print("\n3. First 5 rows:")
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', None)
    print(df_sample.head())
    pd.reset_option('display.max_columns')
    pd.reset_option('display.width')

    # 4. Number of rows (full dataset)
    print(f"\n4. Number of rows (full dataset):")
    print(f"   {meta.number_rows:,} rows (from metadata)")

    # For large files, we might need to count rows in chunks
    # But metadata should have accurate count

    # Step 3: Find firm identifier and year columns
    print("\n5. Identifying potential firm identifier and year columns...")

    # Common firm identifier patterns
    firm_id_patterns = ['stkcd', 'stock', 'code', 'id', 'gvkey', 'firm', 'company', 'ticker']
    year_patterns = ['year', 'fyear', 'annual', 'period', 'date']

    firm_id_cols = []
    year_cols = []

    for col in df_sample.columns:
        col_lower = col.lower()
        if any(pattern in col_lower for pattern in firm_id_patterns):
            firm_id_cols.append(col)
        if any(pattern in col_lower for pattern in year_patterns):
            year_cols.append(col)

    print(f"   Potential firm identifier columns: {firm_id_cols}")
    print(f"   Potential year columns: {year_cols}")

    # If no obvious columns found, show unique counts for all columns
    print("\n6. Unique values per column (sample):")
    for col in df_sample.columns:
        unique_count = df_sample[col].nunique(dropna=True)
        missing_count = df_sample[col].isna().sum()
        print(f"   {col}: {unique_count:,} unique, {missing_count:,} missing")

    # If we have firm identifier and year columns, read full dataset for those columns only
    print("\n7. Reading full dataset for key columns analysis...")

    if firm_id_cols and year_cols:
        # Read all rows but only key columns
        columns_to_read = firm_id_cols + year_cols

        try:
            df_full, meta_full = pyreadstat.read_dta(file_path, usecols=columns_to_read)

            # 5. Number of unique firm identifiers
            if firm_id_cols:
                # Use first firm identifier column
                firm_col = firm_id_cols[0]
                unique_firms = df_full[firm_col].nunique(dropna=True)
                print(f"\n5. Number of unique firm identifiers ({firm_col}): {unique_firms:,}")

            # 6. Min/max of year variable
            if year_cols:
                # Use first year column
                year_col = year_cols[0]
                min_year = df_full[year_col].min()
                max_year = df_full[year_col].max()
                print(f"\n6. Year range ({year_col}): {min_year} to {max_year}")

                # Also show distribution
                print(f"   Year distribution:")
                year_counts = df_full[year_col].value_counts().sort_index()
                for year, count in year_counts.head(10).items():
                    print(f"     {year}: {count:,} rows")
                if len(year_counts) > 10:
                    print(f"     ... and {len(year_counts) - 10} more years")

        except Exception as e:
            print(f"Error reading full dataset for key columns: {e}")
            print("Falling back to sample analysis...")

            # Use sample for analysis
            if firm_id_cols:
                firm_col = firm_id_cols[0]
                unique_firms = df_sample[firm_col].nunique(dropna=True)
                print(f"\n5. Number of unique firm identifiers ({firm_col}) in sample: {unique_firms:,}")

            if year_cols:
                year_col = year_cols[0]
                min_year = df_sample[year_col].min()
                max_year = df_sample[year_col].max()
                print(f"\n6. Year range ({year_col}) in sample: {min_year} to {max_year}")
    else:
        print("\nCould not identify firm identifier or year columns automatically.")
        print("Please specify column names manually.")

    # Additional useful information
    print("\n8. Additional file information:")
    print(f"   File label: {meta.file_label if meta.file_label else 'No label'}")
    print(f"   File created: {meta.creation_time if meta.creation_time else 'Unknown'}")
    print(f"   Number of variables: {meta.number_columns}")

    # Memory usage of sample
    print(f"\n9. Sample data memory usage: {df_sample.memory_usage(deep=True).sum() / (1024*1024):.2f} MB")

if __name__ == "__main__":
    inspect_csmar_data()