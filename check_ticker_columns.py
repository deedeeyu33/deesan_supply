import duckdb

def check_ticker_columns():
    """
    Check if ticker columns exist in relation_cn_sample.parquet.
    """
    parquet_path = "data/relation_cn_sample.parquet"

    print(f"Checking schema of {parquet_path}")
    conn = duckdb.connect(database=':memory:')

    # Get schema
    schema = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()

    print("\nSchema:")
    for col_name, col_type, _, _, _, _ in schema:
        print(f"  {col_name}: {col_type}")

    # Check for ticker columns
    all_columns = [col[0] for col in schema]
    print(f"\nAll columns: {all_columns}")

    # Look for columns with 'ticker' in name (case insensitive)
    ticker_columns = []
    for col in all_columns:
        if 'ticker' in col.lower():
            ticker_columns.append(col)

    if ticker_columns:
        print(f"\nFound ticker columns: {ticker_columns}")
    else:
        print(f"\nNo ticker columns found. Looking for other identifier columns...")
        # Show sample of source and target columns
        print("\nSample of source_company_id and target_company_id:")
        sample = conn.execute(f"""
            SELECT source_company_id, target_company_id
            FROM read_parquet('{parquet_path}')
            LIMIT 10
        """).fetchall()

        for i, (source, target) in enumerate(sample, 1):
            print(f"  {i:2d}. Source: {source}, Target: {target}")

    conn.close()

if __name__ == "__main__":
    check_ticker_columns()