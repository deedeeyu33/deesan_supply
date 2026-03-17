import pyreadstat
import duckdb
import pandas as pd
import numpy as np
import os
from datetime import datetime

def clean_large_relation():
    """
    Clean the large relation.dta file (20GB) using chunked processing.
    """
    input_path = "data/relation.dta"
    output_path = "data/relation_clean.parquet"

    print(f"Input file: {input_path}")
    print(f"Output file: {output_path}")

    # Step 1: Initialize DuckDB connection
    conn = duckdb.connect(database=':memory:')  # in-memory, but we'll use temp tables

    # Step 2: Create temporary staging table
    create_table_sql = """
    CREATE TEMP TABLE staging (
        source_company_id VARCHAR,
        target_company_id VARCHAR,
        rel_type VARCHAR,
        start_ VARCHAR,
        end_ VARCHAR
    );
    """
    conn.execute(create_table_sql)

    # Step 3: Read .dta in chunks and insert into staging
    chunksize = 50000  # Adjust based on memory
    total_rows_before = 0
    chunk_count = 0

    print("Starting chunked reading and insertion...")
    reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, input_path, chunksize=chunksize)

    for chunk_idx, (df, meta) in enumerate(reader):
        total_rows_before += len(df)
        chunk_count += 1

        # Select only necessary columns
        required_cols = ['source_company_id', 'target_company_id', 'rel_type', 'start_', 'end_']
        df_selected = df[required_cols].copy()

        # Convert to string if needed (ensure proper type)
        for col in required_cols:
            if df_selected[col].dtype != 'object':
                df_selected[col] = df_selected[col].astype(str)

        # Insert into DuckDB table
        # Using register to create a temporary view
        conn.register(f"chunk_{chunk_idx}", df_selected)
        conn.execute(f"""
            INSERT INTO staging
            SELECT * FROM chunk_{chunk_idx}
        """)
        conn.unregister(f"chunk_{chunk_idx}")

        if chunk_idx % 20 == 0:
            print(f"  Processed {chunk_idx} chunks, {total_rows_before:,} rows")

    print(f"Total rows loaded: {total_rows_before:,}")
    print(f"Total chunks: {chunk_count}")

    # Step 4: Create cleaned table with transformations
    print("\nCreating cleaned table with transformations...")

    create_clean_sql = """
    CREATE TEMP TABLE cleaned AS
    WITH transformed AS (
        SELECT
            source_company_id,
            target_company_id,
            rel_type,
            start_,
            end_,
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
            -- Extract end_year, default to 2025 if missing
            CASE
                WHEN end_ IS NOT NULL AND end_ != ''
                THEN CAST(SUBSTRING(end_, 1, 4) AS INTEGER)
                ELSE 2025
            END AS end_year
        FROM staging
    )
    SELECT
        source_company_id,
        target_company_id,
        rel_type,
        relation_category,
        start_year,
        end_year
    FROM transformed;
    """
    conn.execute(create_clean_sql)

    # Step 5: Remove exact duplicates
    print("Removing exact duplicates...")
    conn.execute("""
        CREATE TEMP TABLE deduplicated AS
        SELECT DISTINCT * FROM cleaned;
    """)

    # Step 6: Data diagnostics
    print("\n=== Data Diagnostics ===")

    # Row counts
    result = conn.execute("SELECT COUNT(*) as count FROM staging").fetchone()
    print(f"Rows before cleaning: {result[0]:,}")

    result = conn.execute("SELECT COUNT(*) as count FROM cleaned").fetchone()
    print(f"Rows after transformation: {result[0]:,}")

    result = conn.execute("SELECT COUNT(*) as count FROM deduplicated").fetchone()
    print(f"Rows after deduplication: {result[0]:,}")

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

    # Step 7: Save cleaned dataset as Parquet
    print(f"\nSaving to {output_path}...")

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Export deduplicated table to parquet
    conn.execute(f"""
        COPY deduplicated TO '{output_path}' (FORMAT PARQUET, COMPRESSION 'ZSTD');
    """)

    print("Done!")

    # Final summary
    print("\n=== Summary ===")
    print(f"Input: {input_path}")
    print(f"Output: {output_path}")
    print(f"Total rows processed: {total_rows_before:,}")

    # Check file size
    if os.path.exists(output_path):
        size_mb = os.path.getsize(output_path) / (1024 * 1024)
        print(f"Output file size: {size_mb:.2f} MB")

    conn.close()

if __name__ == "__main__":
    clean_large_relation()