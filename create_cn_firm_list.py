import pyreadstat
import duckdb
import os
import time

def create_cn_firm_list():
    """
    Create China-based firm list from company.dta.
    Steps:
    1. Read company.dta in chunks (50,000 rows per chunk)
    2. Keep only company_id and country columns
    3. Filter country == 'CN'
    4. Remove duplicates (keep unique company_id only)
    5. Save as company_cn.parquet
    Returns: (number of rows, number of unique company_id)
    """
    input_path = "data/company.dta"
    output_path = "data/company_cn.parquet"

    print(f"Processing {input_path}")
    print(f"Output: {output_path}")

    # Initialize DuckDB in-memory connection
    conn = duckdb.connect(database=':memory:')
    print("DuckDB connection established.")

    # Create staging table for CN companies (we'll store only company_id)
    create_table_sql = """
    CREATE TABLE cn_companies_raw (
        company_id VARCHAR
    );
    """
    conn.execute(create_table_sql)
    print("Created staging table.")

    # Initialize counters
    total_rows_processed = 0
    cn_rows_found = 0
    chunk_count = 0

    chunksize = 50000
    start_time = time.time()

    print(f"Reading in chunks of {chunksize}...")

    try:
        reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, input_path, chunksize=chunksize)

        for chunk_idx, (df, meta) in enumerate(reader):
            chunk_count += 1
            total_rows_processed += len(df)

            # Ensure required columns exist
            if 'company_id' not in df.columns or 'country' not in df.columns:
                print(f"Warning: Required columns not found in chunk {chunk_idx}")
                continue

            # Select only necessary columns
            df_selected = df[['company_id', 'country']].copy()

            # Convert to string if needed
            for col in ['company_id', 'country']:
                if df_selected[col].dtype != 'object':
                    df_selected[col] = df_selected[col].astype(str)

            # Filter for CN companies
            cn_mask = df_selected['country'] == 'CN'
            df_cn = df_selected[cn_mask].copy()

            cn_rows_in_chunk = len(df_cn)
            cn_rows_found += cn_rows_in_chunk

            # Insert company_ids into DuckDB table if any CN rows found
            if cn_rows_in_chunk > 0:
                # Register temporary view
                conn.register(f"chunk_{chunk_idx}", df_cn[['company_id']])
                conn.execute(f"INSERT INTO cn_companies_raw SELECT * FROM chunk_{chunk_idx}")
                conn.unregister(f"chunk_{chunk_idx}")

            # Progress reporting every 10 chunks
            if chunk_idx % 10 == 0 and chunk_idx > 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_rows_processed / elapsed
                print(f"  Processed {chunk_idx} chunks, {total_rows_processed:,} total rows, {cn_rows_found:,} CN rows")

    except KeyboardInterrupt:
        print("\nProcess interrupted by user.")
        conn.close()
        return None, None
    except Exception as e:
        print(f"\nError during processing: {e}")
        conn.close()
        raise

    elapsed = time.time() - start_time
    rows_per_sec = total_rows_processed / elapsed

    print(f"\nFinished processing.")
    print(f"  Total chunks: {chunk_count}")
    print(f"  Total rows processed: {total_rows_processed:,}")
    print(f"  CN rows found: {cn_rows_found:,}")
    print(f"  Time elapsed: {elapsed:.2f} seconds")
    print(f"  Throughput: {rows_per_sec:,.0f} rows/sec")

    # Create deduplicated table
    print("\nRemoving duplicates (unique company_id)...")
    dedup_start = time.time()

    create_dedup_sql = """
    CREATE TABLE cn_companies_dedup AS
    SELECT DISTINCT company_id
    FROM cn_companies_raw;
    """
    conn.execute(create_dedup_sql)

    dedup_elapsed = time.time() - dedup_start
    print(f"  Deduplication completed in {dedup_elapsed:.2f} seconds")

    # Get counts
    # Number of rows (CN rows before deduplication)
    result_raw = conn.execute("SELECT COUNT(*) as count FROM cn_companies_raw").fetchone()
    cn_rows = result_raw[0]
    # Number of unique company_id
    result_dedup = conn.execute("SELECT COUNT(*) as count FROM cn_companies_dedup").fetchone()
    unique_cn = result_dedup[0]

    print(f"\nCounts:")
    print(f"  CN rows (before deduplication): {cn_rows:,}")
    print(f"  Unique Chinese companies: {unique_cn:,}")

    # Save deduplicated table as Parquet
    print(f"\nSaving to {output_path}...")
    save_start = time.time()

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Export to parquet with compression
    conn.execute(f"""
        COPY cn_companies_dedup TO '{output_path}' (FORMAT PARQUET, COMPRESSION 'ZSTD');
    """)

    save_elapsed = time.time() - save_start
    print(f"  Saved in {save_elapsed:.2f} seconds")

    # Get file size
    if os.path.exists(output_path):
        size_bytes = os.path.getsize(output_path)
        size_mb = size_bytes / (1024 * 1024)
        print(f"  Output file size: {size_mb:.2f} MB")

    # Cleanup
    conn.close()

    # Return counts as requested
    return cn_rows, unique_cn

if __name__ == "__main__":
    rows, unique = create_cn_firm_list()
    if rows is not None and unique is not None:
        print(f"\n=== Final Results ===")
        print(f"Number of rows (CN): {rows:,}")
        print(f"Number of unique company_id: {unique:,}")