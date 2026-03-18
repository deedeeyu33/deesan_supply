import duckdb
import os

def verify_cn_sample():
    """Verify the filtered CN relations sample."""
    parquet_path = "data/relation_cn_sample.parquet"
    cn_parquet = "data/company_cn.parquet"

    if not os.path.exists(parquet_path):
        print(f"Error: {parquet_path} not found")
        return

    print(f"Verifying {parquet_path}")
    conn = duckdb.connect(database=':memory:')

    # 1. Check schema
    print("\n1. Schema:")
    schema = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    for col_name, col_type, _, _, _, _ in schema:
        print(f"  {col_name}: {col_type}")

    # 2. Check row count
    total_rows = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path}')").fetchone()[0]
    print(f"\n2. Total rows: {total_rows:,}")

    # 3. Check unique source companies
    unique_source = conn.execute(f"""
        SELECT COUNT(DISTINCT source_company_id)
        FROM read_parquet('{parquet_path}')
    """).fetchone()[0]
    print(f"3. Unique source companies: {unique_source:,}")

    # 4. Verify filtering conditions
    print("\n4. Verifying filtering conditions:")

    # Check start_year <= 2022
    bad_start = conn.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{parquet_path}')
        WHERE start_year > 2022
    """).fetchone()[0]
    print(f"  Rows with start_year > 2022: {bad_start:,} (should be 0)")

    # Check end_year >= 2010
    bad_end = conn.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{parquet_path}')
        WHERE end_year < 2010
    """).fetchone()[0]
    print(f"  Rows with end_year < 2010: {bad_end:,} (should be 0)")

    # Check that all source companies are in CN list
    cn_sources_not_in_list = conn.execute(f"""
        SELECT COUNT(DISTINCT r.source_company_id)
        FROM read_parquet('{parquet_path}') r
        LEFT JOIN read_parquet('{cn_parquet}') c
        ON r.source_company_id = c.company_id
        WHERE c.company_id IS NULL
    """).fetchone()[0]
    print(f"  Source companies not in CN list: {cn_sources_not_in_list:,} (should be 0)")

    # 5. Check year ranges
    year_stats = conn.execute(f"""
        SELECT
            MIN(start_year) as min_start,
            MAX(start_year) as max_start,
            MIN(end_year) as min_end,
            MAX(end_year) as max_end
        FROM read_parquet('{parquet_path}')
    """).fetchone()
    print(f"\n5. Year ranges:")
    print(f"  start_year: {year_stats[0]} to {year_stats[1]}")
    print(f"  end_year: {year_stats[2]} to {year_stats[3]}")

    # 6. Check relation category distribution
    print("\n6. Relation category distribution:")
    categories = conn.execute(f"""
        SELECT
            relation_category,
            COUNT(*) as count,
            ROUND(COUNT(*) * 100.0 / {total_rows}, 2) as percentage
        FROM read_parquet('{parquet_path}')
        GROUP BY relation_category
        ORDER BY count DESC
    """).fetchall()

    for category, count, pct in categories:
        print(f"  {category}: {count:,} ({pct}%)")

    # 7. Sample rows
    print("\n7. Sample 5 rows:")
    sample = conn.execute(f"""
        SELECT * FROM read_parquet('{parquet_path}')
        LIMIT 5
    """).fetchall()

    for i, row in enumerate(sample, 1):
        print(f"  {i}. {row}")

    conn.close()
    print("\nVerification complete.")

if __name__ == "__main__":
    verify_cn_sample()