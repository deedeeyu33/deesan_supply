import pyreadstat
import pandas as pd
import numpy as np
import time

def inspect_csmar_full():
    """
    Full inspection of csmar_firm_data_raw.dta.
    """
    file_path = "data/csmar_firm_data_raw.dta"

    print(f"Full inspection of {file_path}")
    print("=" * 60)

    start_time = time.time()

    # Read metadata first
    try:
        _, meta = pyreadstat.read_dta(file_path, metadataonly=True)
    except Exception as e:
        print(f"Error reading metadata: {e}")
        return

    # 1. Column names
    print("\n1. COLUMN NAMES:")
    print("-" * 40)
    for i, col in enumerate(meta.column_names, 1):
        print(f"   {i:2d}. {col}")

    # Read full dataset
    print(f"\nReading full dataset ({meta.number_rows:,} rows)...")
    read_start = time.time()

    try:
        df, meta = pyreadstat.read_dta(file_path)
    except Exception as e:
        print(f"Error reading full dataset: {e}")
        print("Trying chunked reading...")
        # Try chunked reading
        chunksize = 50000
        chunks = []
        reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, file_path, chunksize=chunksize)

        for chunk_idx, (chunk_df, chunk_meta) in enumerate(reader):
            chunks.append(chunk_df)
            if chunk_idx % 10 == 0:
                print(f"  Read chunk {chunk_idx}, {sum(len(c) for c in chunks):,} rows so far...")

        df = pd.concat(chunks, ignore_index=True)
        print(f"  Finished reading all chunks")

    read_time = time.time() - read_start
    print(f"Read completed in {read_time:.2f} seconds")
    print(f"Data shape: {df.shape[0]:,} rows × {df.shape[1]} columns")

    # 2. Data types
    print("\n2. DATA TYPES:")
    print("-" * 40)
    for col in df.columns:
        dtype = df[col].dtype
        print(f"   {col}: {dtype}")

    # 3. First 5 rows
    print("\n3. FIRST 5 ROWS:")
    print("-" * 40)
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', None)
    pd.set_option('display.max_colwidth', 20)
    print(df.head())
    pd.reset_option('display.max_columns')
    pd.reset_option('display.width')
    pd.reset_option('display.max_colwidth')

    # 4. Number of rows
    print(f"\n4. NUMBER OF ROWS:")
    print("-" * 40)
    print(f"   {len(df):,} rows")

    # 5. Number of unique firm identifiers
    print(f"\n5. UNIQUE FIRM IDENTIFIERS:")
    print("-" * 40)

    # Identify firm identifier column
    # Based on column names, likely "股票代码" (stock code)
    firm_id_col = "股票代码"

    if firm_id_col in df.columns:
        unique_firms = df[firm_id_col].nunique(dropna=True)
        print(f"   Column '{firm_id_col}': {unique_firms:,} unique values")

        # Also check "股票简称" (stock abbreviation)
        stock_name_col = "股票简称"
        if stock_name_col in df.columns:
            unique_names = df[stock_name_col].nunique(dropna=True)
            print(f"   Column '{stock_name_col}': {unique_names:,} unique values")

            # Check relationship between code and name
            code_name_pairs = df[[firm_id_col, stock_name_col]].drop_duplicates()
            codes_per_name = code_name_pairs.groupby(stock_name_col)[firm_id_col].nunique()
            names_per_code = code_name_pairs.groupby(firm_id_col)[stock_name_col].nunique()

            multi_code_names = (codes_per_name > 1).sum()
            multi_name_codes = (names_per_code > 1).sum()

            if multi_code_names > 0:
                print(f"   Warning: {multi_code_names:,} names map to multiple codes")
            if multi_name_codes > 0:
                print(f"   Warning: {multi_name_codes:,} codes map to multiple names")
    else:
        print(f"   Firm identifier column '{firm_id_col}' not found")
        # Try to find any column with high uniqueness that could be firm ID
        print(f"   Searching for potential firm identifier columns...")
        for col in df.columns:
            unique_pct = df[col].nunique(dropna=True) / len(df) * 100
            if unique_pct < 20 and unique_pct > 0.1:  # Reasonable for firm ID
                print(f"     {col}: {df[col].nunique(dropna=True):,} unique values ({unique_pct:.1f}%)")

    # 6. Min/max of year variable
    print(f"\n6. YEAR/DATE ANALYSIS:")
    print("-" * 40)

    # Identify date/year column - likely "统计截止日期" (statistical cutoff date)
    date_col = "统计截止日期"

    if date_col in df.columns:
        print(f"   Column '{date_col}':")

        # Check data type and convert if needed
        if df[date_col].dtype == 'object':
            # Try to parse as datetime
            try:
                df['_parsed_date'] = pd.to_datetime(df[date_col], errors='coerce')
                valid_dates = df['_parsed_date'].notna().sum()
                print(f"     Successfully parsed {valid_dates:,} dates ({valid_dates/len(df)*100:.1f}%)")

                # Extract year
                df['_year'] = df['_parsed_date'].dt.year
                min_year = df['_year'].min()
                max_year = df['_year'].max()
                print(f"     Year range: {min_year} to {max_year}")

                # Year distribution
                year_counts = df['_year'].value_counts().sort_index()
                print(f"     Year distribution:")
                for year, count in year_counts.items():
                    print(f"       {year}: {count:,} rows")

                # Clean up temporary columns
                df.drop(['_parsed_date', '_year'], axis=1, inplace=True, errors='ignore')

            except Exception as e:
                print(f"     Error parsing dates: {e}")
                # Show unique values
                unique_dates = df[date_col].nunique(dropna=True)
                sample_dates = df[date_col].dropna().unique()[:10]
                print(f"     {unique_dates:,} unique values")
                print(f"     Sample: {sample_dates}")
        else:
            # Already numeric or datetime
            min_val = df[date_col].min()
            max_val = df[date_col].max()
            print(f"     Range: {min_val} to {max_val}")

            # If it looks like year (4-digit numbers around 1990-2025)
            if min_val > 1900 and max_val < 2100:
                print(f"     Appears to be year values")
                year_counts = df[date_col].value_counts().sort_index()
                print(f"     Year distribution:")
                for year, count in year_counts.items():
                    print(f"       {int(year)}: {count:,} rows")
    else:
        print(f"   Date column '{date_col}' not found")
        # Search for any column that might be year/date
        print(f"   Searching for potential date/year columns...")
        for col in df.columns:
            col_lower = col.lower()
            if 'year' in col_lower or 'date' in col_lower or '时间' in col or '日期' in col:
                print(f"     {col}: {df[col].dtype}, unique values: {df[col].nunique(dropna=True):,}")

    # Additional useful information
    print(f"\n7. ADDITIONAL STATISTICS:")
    print("-" * 40)

    # Missing values analysis
    print(f"   Missing values per column:")
    missing_summary = []
    for col in df.columns:
        missing_count = df[col].isna().sum()
        missing_pct = missing_count / len(df) * 100
        if missing_count > 0:
            missing_summary.append((col, missing_count, missing_pct))

    # Sort by missing count descending
    missing_summary.sort(key=lambda x: x[1], reverse=True)

    for col, count, pct in missing_summary[:10]:  # Top 10
        print(f"     {col}: {count:,} missing ({pct:.1f}%)")

    if len(missing_summary) > 10:
        print(f"     ... and {len(missing_summary) - 10} more columns with missing values")

    # Numeric columns summary
    print(f"\n   Numeric columns summary:")
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    for col in numeric_cols[:10]:  # First 10 numeric columns
        if df[col].notna().sum() > 0:  # Has some non-null values
            mean_val = df[col].mean()
            std_val = df[col].std()
            min_val = df[col].min()
            max_val = df[col].max()
            print(f"     {col}: mean={mean_val:.4f}, std={std_val:.4f}, range=[{min_val:.4f}, {max_val:.4f}]")

    # Memory usage
    print(f"\n8. MEMORY USAGE:")
    print("-" * 40)
    mem_mb = df.memory_usage(deep=True).sum() / (1024 * 1024)
    print(f"   DataFrame memory: {mem_mb:.2f} MB")

    total_time = time.time() - start_time
    print(f"\nTotal inspection time: {total_time:.2f} seconds")

if __name__ == "__main__":
    inspect_csmar_full()