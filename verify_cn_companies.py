import duckdb
import pandas as pd
import os

def verify_cn_companies():
    """
    Verify the extracted Chinese companies parquet file.
    """
    parquet_path = "data/company_cn.parquet"

    if not os.path.exists(parquet_path):
        print(f"Error: {parquet_path} not found")
        return

    print(f"Verifying {parquet_path}")

    # Connect to DuckDB
    conn = duckdb.connect(database=':memory:')

    # 1. Check schema
    print("\n1. Schema:")
    schema = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    for col_name, col_type, _, _, _, _ in schema:
        print(f"  {col_name}: {col_type}")

    # 2. Check row count
    total_rows = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path}')").fetchone()[0]
    print(f"\n2. Total unique companies: {total_rows:,}")

    # 3. Check for duplicates
    duplicate_count = conn.execute(f"""
        SELECT COUNT(*) - COUNT(DISTINCT company_id)
        FROM read_parquet('{parquet_path}')
    """).fetchone()[0]

    if duplicate_count == 0:
        print(f"  ✓ No duplicate company_id values")
    else:
        print(f"  ✗ {duplicate_count:,} duplicate company_id values found")

    # 4. Sample data
    print("\n3. Sample 20 company_id values (sorted):")
    sample = conn.execute(f"""
        SELECT company_id
        FROM read_parquet('{parquet_path}')
        ORDER BY CAST(company_id AS INTEGER)
        LIMIT 20
    """).fetchall()

    for i, (company_id,) in enumerate(sample, 1):
        print(f"  {i:2d}. {company_id}")

    # 5. Check distribution of company_id lengths
    print("\n4. Company ID length distribution:")
    id_lengths = conn.execute(f"""
        SELECT LENGTH(company_id) as id_length, COUNT(*) as count,
               ROUND(COUNT(*) * 100.0 / {total_rows}, 2) as percentage
        FROM read_parquet('{parquet_path}')
        GROUP BY LENGTH(company_id)
        ORDER BY count DESC
    """).fetchall()

    for id_len, count, pct in id_lengths:
        print(f"  Length {id_len}: {count:,} ({pct}%)")

    # 6. Check for non-numeric values
    print("\n5. Data quality checks:")
    non_numeric = conn.execute(f"""
        SELECT COUNT(*)
        FROM read_parquet('{parquet_path}')
        WHERE TRY_CAST(company_id AS INTEGER) IS NULL
    """).fetchone()[0]

    if non_numeric == 0:
        print(f"  ✓ All company_id values are numeric")
    else:
        print(f"  ✗ {non_numeric:,} non-numeric company_id values")

    # 7. Quick check with original data (sample verification)
    print("\n6. Cross-check with original company.dta (first 100,000 rows):")
    # Read a sample from original file to verify CN filtering
    import pyreadstat

    sample_size = 100000
    chunksize = 20000
    cn_in_sample = 0
    total_in_sample = 0

    reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, "data/company.dta", chunksize=chunksize)

    for chunk_idx, (df, meta) in enumerate(reader):
        if 'company_id' in df.columns and 'country' in df.columns:
            total_in_sample += len(df)
            cn_mask = df['country'] == 'CN'
            cn_in_sample += cn_mask.sum()

        if total_in_sample >= sample_size:
            break

    if total_in_sample > 0:
        print(f"  Sampled {total_in_sample:,} rows from company.dta")
        print(f"  Found {cn_in_sample:,} rows with country='CN'")
        cn_percentage = (cn_in_sample / total_in_sample) * 100
        print(f"  CN percentage in sample: {cn_percentage:.2f}%")

        # Estimate total CN companies in full dataset
        if cn_percentage > 0:
            estimated_total_cn = (cn_in_sample / total_in_sample) * 3760000  # approx total rows
            print(f"  Estimated total CN companies (approx): {estimated_total_cn:,.0f}")

    conn.close()
    print("\nVerification complete.")

if __name__ == "__main__":
    verify_cn_companies()