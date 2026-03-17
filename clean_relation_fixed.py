import pyreadstat
import duckdb
import pandas as pd
import numpy as np
import os
import time
import sys

def clean_large_relation_fixed():
    """
    Clean the large relation.dta file with fix for 4000 end year.
    """
    input_path = "data/relation.dta"
    output_path = "data/relation_clean.parquet"
    db_path = "data/relation_processing_v2.db"

    print(f"Input file: {input_path}")
    print(f"Output file: {output_path}")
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

    # Create staging table
    create_table_sql = """
    CREATE TABLE staging (
        source_company_id VARCHAR,
        target_company_id VARCHAR,
        rel_type VARCHAR,
        start_ VARCHAR,
        end_ VARCHAR
    );
    """
    conn.execute(create_table_sql)
    print("Created staging table.")

    # Read .dta in chunks and insert into staging
    chunksize = 50000
    total_rows_before = 0
    chunk_count = 0
    start_time = time.time()

    print(f"\nStarting chunked reading (chunksize={chunksize})...")
    reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, input_path, chunksize=chunksize)

    try:
        for chunk_idx, (df, meta) in enumerate(reader):
            total_rows_before += len(df)
            chunk_count += 1

            # Select only necessary columns
            required_cols = ['source_company_id', 'target_company_id', 'rel_type', 'start_', 'end_']
            df_selected = df[required_cols].copy()

            # Convert to string if needed
            for col in required_cols:
                if df_selected[col].dtype != 'object':
                    df_selected[col] = df_selected[col].astype(str)

            # Insert into DuckDB table
            conn.register("temp_chunk", df_selected)
            conn.execute("INSERT INTO staging SELECT * FROM temp_chunk")
            conn.unregister("temp_chunk")

            # Progress reporting
            if chunk_idx % 20 == 0 and chunk_idx > 0:
                elapsed = time.time() - start_time
                rows_per_sec = total_rows_before / elapsed
                print(f"  Processed {chunk_idx} chunks, {total_rows_before:,} rows ({rows_per_sec:,.0f} rows/sec)")

    except KeyboardInterrupt:
        print("\nProcess interrupted by user.")
        conn.close()
        if os.path.exists(db_path):
            os.remove(db_path)
        sys.exit(1)
    except Exception as e:
        print(f"\nError during processing: {e}")
        conn.close()
        if os.path.exists(db_path):
            os.remove(db_path)
        raise

    elapsed = time.time() - start_time
    rows_per_sec = total_rows_before / elapsed
    print(f"\nFinished reading all chunks.")
    print(f"  Total chunks: {chunk_count}")
    print(f"  Total rows: {total_rows_before:,}")
    print(f"  Time elapsed: {elapsed:.2f} seconds")
    print(f"  Throughput: {rows_per_sec:,.0f} rows/sec")

    # Step: Create cleaned table with transformations
    print("\nCreating cleaned table with transformations...")
    transform_start = time.time()

    # First, compute diagnostics on staging table before transformation
    print("  Computing data quality metrics...")
    # Count rows with end_ containing 4000
    end_4000_count = conn.execute("""
        SELECT COUNT(*) FROM staging
        WHERE end_ LIKE '%4000%'
    """).fetchone()[0]
    print(f"  Rows with end_ containing '4000': {end_4000_count:,}")

    # Count rows with missing or empty end_
    missing_end_count = conn.execute("""
        SELECT COUNT(*) FROM staging
        WHERE end_ IS NULL OR end_ = ''
    """).fetchone()[0]
    print(f"  Rows with missing/empty end_: {missing_end_count:,}")

    # FIX: Handle end_ year 4000 and other unrealistic future dates
    # If extracted end_year > 2100, treat as missing and default to 2025
    create_clean_sql = """
    CREATE TABLE cleaned AS
    SELECT
        source_company_id,
        target_company_id,
        rel_type,
        -- Create relation_category
        CASE
            WHEN rel_type = 'SUPPLIER' THEN 'supplier'
            WHEN rel_type = 'CUSTOMER' THEN 'customer'
            WHEN rel_type = 'COMPETITOR' THEN 'competitor'
            WHEN rel_type LIKE 'PARTNER%' THEN 'partner'
            ELSE 'other'
        END AS relation_category,
        -- Extract start_year
        CASE
            WHEN start_ IS NOT NULL AND start_ != ''
            THEN CAST(SUBSTRING(start_, 1, 4) AS INTEGER)
            ELSE NULL
        END AS start_year,
        -- Extract end_year, correct unrealistic future dates (>2100) to 2025
        CASE
            WHEN end_ IS NULL OR end_ = '' THEN 2025
            WHEN CAST(SUBSTRING(end_, 1, 4) AS INTEGER) > 2100 THEN 2025
            ELSE CAST(SUBSTRING(end_, 1, 4) AS INTEGER)
        END AS end_year
    FROM staging;
    """
    conn.execute(create_clean_sql)
    transform_elapsed = time.time() - transform_start
    print(f"  Transformation completed in {transform_elapsed:.2f} seconds")

    # Drop staging table to save space
    print("Dropping staging table to free space...")
    conn.execute("DROP TABLE staging")

    # Step: Remove exact duplicates
    print("Removing exact duplicates...")
    dedup_start = time.time()
    conn.execute("""
        CREATE TABLE deduplicated AS
        SELECT DISTINCT * FROM cleaned;
    """)
    dedup_elapsed = time.time() - dedup_start
    print(f"  Deduplication completed in {dedup_elapsed:.2f} seconds")

    # Drop cleaned table to save space
    print("Dropping intermediate cleaned table...")
    conn.execute("DROP TABLE cleaned")

    # Step: Data diagnostics
    print("\n=== Data Diagnostics ===")

    # Row counts
    result = conn.execute("SELECT COUNT(*) as count FROM deduplicated").fetchone()
    total_rows_after = result[0]
    print(f"Rows before cleaning: {total_rows_before:,}")
    print(f"Rows after deduplication: {total_rows_after:,}")
    print(f"Duplicate rows removed: {total_rows_before - total_rows_after:,}")
    print(f"Reduction: {((total_rows_before - total_rows_after) / total_rows_before * 100):.2f}%")

    # Distribution of relation_category
    print("\nDistribution of relation_category:")
    category_dist = conn.execute("""
        SELECT relation_category, COUNT(*) as count,
               ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM deduplicated), 2) as percentage
        FROM deduplicated
        GROUP BY relation_category
        ORDER BY count DESC
    """).fetchall()

    for category, count, pct in category_dist:
        print(f"  {category}: {count:,} ({pct}%)")

    # Min and max years
    print("\nYear ranges:")
    year_stats = conn.execute("""
        SELECT
            MIN(start_year) as min_start_year,
            MAX(start_year) as max_start_year,
            MIN(end_year) as min_end_year,
            MAX(end_year) as max_end_year
        FROM deduplicated
        WHERE start_year IS NOT NULL
    """).fetchone()

    print(f"  start_year: {year_stats[0]} to {year_stats[1]}")
    print(f"  end_year: {year_stats[2]} to {year_stats[3]}")

    # Check for NULL start years
    null_start = conn.execute("""
        SELECT COUNT(*) FROM deduplicated WHERE start_year IS NULL
    """).fetchone()[0]
    if null_start > 0:
        print(f"  Warning: {null_start:,} rows have NULL start_year")

    # Check distribution of end_year (especially 2025 vs others)
    print("\nEnd_year distribution (top 10):")
    end_year_dist = conn.execute("""
        SELECT end_year, COUNT(*) as count,
               ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM deduplicated), 2) as percentage
        FROM deduplicated
        GROUP BY end_year
        ORDER BY count DESC
        LIMIT 10
    """).fetchall()

    for year, count, pct in end_year_dist:
        print(f"  {year}: {count:,} ({pct}%)")

    # Summary of data corrections
    print(f"\nData corrections applied:")
    print(f"  Rows with end_ containing '4000' (future placeholder): {end_4000_count:,}")
    print(f"  Rows with missing/empty end_: {missing_end_count:,}")
    print(f"  Total rows with end_year set to 2025: {end_4000_count + missing_end_count:,}")

    # Step: Save cleaned dataset as Parquet
    print(f"\nSaving to {output_path}...")
    save_start = time.time()

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Export deduplicated table to parquet with compression
    conn.execute(f"""
        COPY deduplicated TO '{output_path}' (FORMAT PARQUET, COMPRESSION 'ZSTD');
    """)

    save_elapsed = time.time() - save_start
    print(f"  Saved in {save_elapsed:.2f} seconds")

    # Get file size
    if os.path.exists(output_path):
        size_bytes = os.path.getsize(output_path)
        size_mb = size_bytes / (1024 * 1024)
        size_gb = size_bytes / (1024 * 1024 * 1024)
        print(f"  Output file size: {size_mb:.2f} MB ({size_gb:.2f} GB)")

    # Step: Cleanup
    print("\nCleaning up temporary database...")
    conn.close()
    if os.path.exists(db_path):
        os.remove(db_path)
        print(f"  Removed {db_path}")

    total_elapsed = time.time() - start_time
    print(f"\n=== Processing Summary ===")
    print(f"Total processing time: {total_elapsed:.2f} seconds")
    print(f"Input rows: {total_rows_before:,}")
    print(f"Output rows: {total_rows_after:,}")
    print(f"Output saved to: {output_path}")

if __name__ == "__main__":
    clean_large_relation_fixed()