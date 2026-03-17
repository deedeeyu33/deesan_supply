import pyreadstat
import duckdb
import pandas as pd
import numpy as np
import os

def test_clean_small():
    """
    Test cleaning on first few chunks only.
    """
    input_path = "data/relation.dta"
    output_path = "data/relation_clean_test.parquet"

    print(f"Testing on first few chunks of {input_path}")

    # Initialize DuckDB
    conn = duckdb.connect(database=':memory:')

    # Create staging table
    conn.execute("""
    CREATE TEMP TABLE staging (
        source_company_id VARCHAR,
        target_company_id VARCHAR,
        rel_type VARCHAR,
        start_ VARCHAR,
        end_ VARCHAR
    );
    """)

    # Read only first 3 chunks
    chunksize = 10000
    total_rows = 0
    reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, input_path, chunksize=chunksize)

    for chunk_idx, (df, meta) in enumerate(reader):
        if chunk_idx >= 3:
            break

        total_rows += len(df)
        print(f"Chunk {chunk_idx}: {len(df)} rows")

        # Select columns
        df_selected = df[['source_company_id', 'target_company_id', 'rel_type', 'start_', 'end_']].copy()

        # Insert
        conn.register(f"chunk_{chunk_idx}", df_selected)
        conn.execute(f"INSERT INTO staging SELECT * FROM chunk_{chunk_idx}")
        conn.unregister(f"chunk_{chunk_idx}")

    print(f"Total rows loaded: {total_rows}")

    # Test transformations
    test_sql = """
    SELECT
        source_company_id,
        target_company_id,
        rel_type,
        start_,
        end_,
        CASE
            WHEN rel_type = 'SUPPLIER' THEN 'supplier'
            WHEN rel_type = 'CUSTOMER' THEN 'customer'
            WHEN rel_type = 'COMPETITOR' THEN 'competitor'
            WHEN rel_type LIKE 'PARTNER%' THEN 'partner'
            ELSE 'other'
        END AS relation_category,
        CASE
            WHEN start_ IS NOT NULL AND start_ != ''
            THEN CAST(SUBSTRING(start_, 1, 4) AS INTEGER)
            ELSE NULL
        END AS start_year,
        CASE
            WHEN end_ IS NOT NULL AND end_ != ''
            THEN CAST(SUBSTRING(end_, 1, 4) AS INTEGER)
            ELSE 2025
        END AS end_year
    FROM staging
    LIMIT 10;
    """

    print("\nSample transformed rows:")
    results = conn.execute(test_sql).fetchall()
    for row in results:
        print(row)

    # Check for empty/missing end_
    missing_end = conn.execute("""
        SELECT COUNT(*) FROM staging
        WHERE end_ IS NULL OR end_ = ''
    """).fetchone()[0]
    print(f"\nRows with missing end_: {missing_end}")

    # Check relation categories
    categories = conn.execute("""
        SELECT
            CASE
                WHEN rel_type = 'SUPPLIER' THEN 'supplier'
                WHEN rel_type = 'CUSTOMER' THEN 'customer'
                WHEN rel_type = 'COMPETITOR' THEN 'competitor'
                WHEN rel_type LIKE 'PARTNER%' THEN 'partner'
                ELSE 'other'
            END AS category,
            COUNT(*)
        FROM staging
        GROUP BY 1
        ORDER BY 2 DESC
    """).fetchall()

    print("\nCategory distribution:")
    for cat, count in categories:
        print(f"  {cat}: {count}")

    # Create cleaned table
    conn.execute("""
    CREATE TEMP TABLE cleaned AS
    WITH transformed AS (
        SELECT
            source_company_id,
            target_company_id,
            rel_type,
            start_,
            end_,
            CASE
                WHEN rel_type = 'SUPPLIER' THEN 'supplier'
                WHEN rel_type = 'CUSTOMER' THEN 'customer'
                WHEN rel_type = 'COMPETITOR' THEN 'competitor'
                WHEN rel_type LIKE 'PARTNER%' THEN 'partner'
                ELSE 'other'
            END AS relation_category,
            CASE
                WHEN start_ IS NOT NULL AND start_ != ''
                THEN CAST(SUBSTRING(start_, 1, 4) AS INTEGER)
                ELSE NULL
            END AS start_year,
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
    """)

    # Deduplicate
    conn.execute("""
        CREATE TEMP TABLE deduplicated AS
        SELECT DISTINCT * FROM cleaned;
    """)

    print(f"\nRows before dedup: {conn.execute('SELECT COUNT(*) FROM cleaned').fetchone()[0]}")
    print(f"Rows after dedup: {conn.execute('SELECT COUNT(*) FROM deduplicated').fetchone()[0]}")

    # Save test output
    conn.execute(f"""
        COPY deduplicated TO '{output_path}' (FORMAT PARQUET);
    """)

    print(f"\nTest output saved to {output_path}")
    conn.close()

if __name__ == "__main__":
    test_clean_small()