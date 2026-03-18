import pyreadstat
import pandas as pd
import numpy as np

def inspect_company_dta():
    """
    Inspect company.dta safely without loading full dataset.
    Reads first 50,000 rows using chunked reading.
    """
    file_path = "data/company.dta"
    max_rows = 50000
    chunksize = 10000

    print(f"Inspecting {file_path} (first {max_rows:,} rows)...\n")

    # Step 1: Read metadata first
    _, meta = pyreadstat.read_dta(file_path, metadataonly=True)

    print("1. All column names:")
    for i, col in enumerate(meta.column_names):
        print(f"   {i+1:2d}. {col}")

    # Step 2: Read first 50,000 rows in chunks
    print(f"\n2. Reading first {max_rows:,} rows in chunks of {chunksize:,}...")

    all_data = []
    total_rows = 0
    reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, file_path, chunksize=chunksize)

    for chunk_idx, (df, meta) in enumerate(reader):
        all_data.append(df)
        total_rows += len(df)

        if total_rows >= max_rows:
            # Keep only up to max_rows
            excess = total_rows - max_rows
            if excess > 0:
                all_data[-1] = df.iloc[:-excess]
                total_rows = max_rows
            break

    # Combine chunks
    if all_data:
        df_sample = pd.concat(all_data, ignore_index=True)
        print(f"   Successfully read {len(df_sample):,} rows")

        # Data types
        print("\n3. Data types:")
        for col in df_sample.columns:
            dtype = df_sample[col].dtype
            print(f"   {col}: {dtype}")

        # First 5 rows
        print("\n4. First 5 rows:")
        pd.set_option('display.max_columns', None)
        pd.set_option('display.width', None)
        print(df_sample.head())
        pd.reset_option('display.max_columns')
        pd.reset_option('display.width')

        # Step 3: Identify key columns
        print("\n5. Identifying key columns...")

        # Potential identifier columns
        id_keywords = ['id', 'key', 'gvkey', 'factset', 'cusip', 'isin', 'sedol', 'ticker', 'code']
        id_cols = []
        for col in df_sample.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in id_keywords):
                id_cols.append(col)

        # Country/region columns
        location_keywords = ['country', 'nation', 'region', 'loc', 'state', 'city', 'address']
        location_cols = []
        for col in df_sample.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in location_keywords):
                location_cols.append(col)

        # Exchange/listing columns
        exchange_keywords = ['exchange', 'ticker', 'listing', 'market', 'stock', 'bourse']
        exchange_cols = []
        for col in df_sample.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in exchange_keywords):
                exchange_cols.append(col)

        print(f"   Potential identifier columns: {id_cols}")
        print(f"   Potential country/region columns: {location_cols}")
        print(f"   Potential exchange/listing columns: {exchange_cols}")

        # Step 4: Show value distribution for key columns
        key_cols = id_cols + location_cols + exchange_cols
        key_cols = list(set(key_cols))  # Remove duplicates

        print("\n6. Value distribution for key columns (top 20 unique values):")

        for col in key_cols:
            if col in df_sample.columns:
                print(f"\n   --- {col} ---")

                # Get value counts
                value_counts = df_sample[col].value_counts(dropna=False).head(20)

                if len(value_counts) == 0:
                    print("      No values")
                else:
                    total = len(df_sample)
                    for val, count in value_counts.items():
                        percentage = (count / total) * 100
                        print(f"      {val}: {count:,} ({percentage:.2f}%)")

                # Show unique count
                unique_count = df_sample[col].nunique(dropna=True)
                print(f"      Unique values: {unique_count:,}")

                # Show missing count
                missing_count = df_sample[col].isna().sum()
                if missing_count > 0:
                    print(f"      Missing values: {missing_count:,} ({missing_count/total*100:.2f}%)")
            else:
                print(f"\n   --- {col} --- (column not found in sample)")

        # Additional analysis: check for obvious company_id column
        print("\n7. Additional analysis:")

        # Check if any column looks like a primary key (high uniqueness)
        for col in df_sample.columns:
            unique_pct = df_sample[col].nunique(dropna=True) / len(df_sample) * 100
            if unique_pct > 95:  # Very high uniqueness
                print(f"   {col}: {df_sample[col].nunique(dropna=True):,} unique values ({unique_pct:.1f}%) - potential primary key")

        # Check for numeric vs string identifiers
        print("\n   Numeric vs string identifiers:")
        for col in id_cols:
            if col in df_sample.columns:
                dtype = df_sample[col].dtype
                sample_vals = df_sample[col].dropna().head(3).tolist()
                print(f"   {col}: {dtype}, sample: {sample_vals}")

    else:
        print("   No data read")

    print("\nInspection complete.")

if __name__ == "__main__":
    inspect_company_dta()