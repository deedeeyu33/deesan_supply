import pyreadstat
import duckdb
import pandas as pd
import os
import time

def extract_cn_firms():
    """
    Extract Chinese (CN) companies from company.dta in memory-efficient way.
    """
    input_path = "data/company.dta"
    output_path = "data/company_cn.parquet"
    db_path = "data/company_cn_extract.db"

    print(f"Extracting Chinese firms from {input_path}")
    print(f"Output: {output_path}")
    print(f"Temporary database: {db_path}")

    # Remove existing files
    if os.path.exists(db_path):
        print(f"Removing existing database file {db_path}")
        os.remove(db_path)
    if os.path.exists(output_path):
        print(f"Removing existing output file {output_path}")
        os.remove(output_path)

    # Initialize DuckDB connection with file database
    conn = duckdb.connect(database=db_path)
    print("DuckDB connection established.")

    # Create staging table for CN companies
    create_table_sql = """
    CREATE TABLE cn_companies_raw (
        company_id VARCHAR,
        country VARCHAR
    );
    """
    conn.execute(create_table_sql)
    print("Created staging table.")

    # Read .dta in chunks and filter for CN companies
    chunksize = 50000
    total_rows_processed = 0
    cn_rows_found = 0
    chunk_count = 0
    start_time = time.time()

    print(f"\nProcessing chunks (size={chunksize})...")
    reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, input_path, chunksize=chunksize)

    try:
        for chunk_idx, (df, meta) in enumerate(reader):
            chunk_count += 1
            total_rows_processed += len(df)

            # Select only necessary columns
            if 'company_id' not in df.columns or 'country' not in df.columns:
                print(f"Warning: Required columns not found in chunk {chunk_idx}")
                continue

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

            # Insert into DuckDB table if any CN rows found
            if cn_rows_in_chunk > 0:
                conn.register(f"chunk_{chunk_idx}", df_cn)
                conn.execute(f"INSERT INTO cn_companies_raw SELECT * FROM chunk_{chunk_idx}")
                conn.unregister(f"chunk_{chunk_idx}")

            # Progress reporting
            if chunk_idx % 10 == 0 and chunk_idx > 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_rows_processed / elapsed
                print(f"  Processed {chunk_idx} chunks, {total_rows_processed:,} total rows, {cn_rows_found:,} CN rows found")

    except KeyboardInterrupt:
        print("\nProcess interrupted by user.")
        conn.close()
        if os.path.exists(db_path):
            os.remove(db_path)
        return
    except Exception as e:
        print(f"\nError during processing: {e}")
        conn.close()
        if os.path.exists(db_path):
            os.remove(db_path)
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

    # Get statistics
    result = conn.execute("SELECT COUNT(*) as count FROM cn_companies_dedup").fetchone()
    unique_cn_firms = result[0]
    print(f"\nUnique Chinese firms: {unique_cn_firms:,}")

    # Sample 10 rows
    print("\nSample 10 company_id values:")
    sample = conn.execute("""
        SELECT company_id
        FROM cn_companies_dedup
        ORDER BY CAST(company_id AS INTEGER)
        LIMIT 10
    """).fetchall()

    for i, (company_id,) in enumerate(sample, 1):
        print(f"  {i:2d}. {company_id}")

    # Save as Parquet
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

    # Additional diagnostics
    print("\n=== Additional Diagnostics ===")

    # Check distribution of company_id lengths (to ensure consistency)
    id_lengths = conn.execute("""
        SELECT LENGTH(company_id) as id_length, COUNT(*) as count
        FROM cn_companies_dedup
        GROUP BY LENGTH(company_id)
        ORDER BY count DESC
        LIMIT 5
    """).fetchall()

    print("Company ID length distribution:")
    for id_len, count in id_lengths:
        print(f"  Length {id_len}: {count:,}")

    # Check for any non-numeric IDs (potential data quality issues)
    non_numeric = conn.execute("""
        SELECT COUNT(*)
        FROM cn_companies_dedup
        WHERE TRY_CAST(company_id AS INTEGER) IS NULL
    """).fetchone()[0]

    if non_numeric > 0:
        print(f"  Non-numeric company_id values: {non_numeric:,}")

    # Cleanup
    print("\nCleaning up temporary database...")
    conn.close()
    if os.path.exists(db_path):
        os.remove(db_path)
        print(f"  Removed {db_path}")

    total_elapsed = time.time() - start_time
    print(f"\n=== Processing Summary ===")
    print(f"Total processing time: {total_elapsed:.2f} seconds")
    print(f"Total rows processed: {total_rows_processed:,}")
    print(f"Unique Chinese firms: {unique_cn_firms:,}")
    print(f"Output saved to: {output_path}")

    return unique_cn_firms

if __name__ == "__main__":
    extract_cn_firms()