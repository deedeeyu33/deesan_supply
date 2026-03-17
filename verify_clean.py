import duckdb
import pandas as pd
import os

def verify_cleaned_dataset():
    parquet_path = "data/relation_clean.parquet"

    if not os.path.exists(parquet_path):
        print(f"Error: {parquet_path} not found")
        return

    print(f"Verifying {parquet_path}")

    # Connect to DuckDB
    conn = duckdb.connect(database=':memory:')

    # 1. Check column names and data types
    print("\n1. Column names and types:")
    schema = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    for col_name, col_type, _, _, _, _ in schema:
        print(f"  {col_name}: {col_type}")

    expected_columns = ['source_company_id', 'target_company_id', 'rel_type',
                       'relation_category', 'start_year', 'end_year']
    actual_columns = [col[0] for col in schema]

    if set(actual_columns) == set(expected_columns):
        print("  ✓ All expected columns present")
    else:
        print(f"  ✗ Column mismatch. Expected: {expected_columns}")
        print(f"    Actual: {actual_columns}")

    # 2. Check row count
    total_rows = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path}')").fetchone()[0]
    print(f"\n2. Total rows: {total_rows:,}")

    # 3. Check for duplicate rows
    duplicate_count = conn.execute(f"""
        SELECT COUNT(*) - COUNT(DISTINCT (source_company_id, target_company_id, rel_type, relation_category, start_year, end_year))
        FROM read_parquet('{parquet_path}')
    """).fetchone()[0]

    if duplicate_count == 0:
        print(f"  ✓ No duplicate rows")
    else:
        print(f"  ✗ {duplicate_count:,} duplicate rows found")

    # 4. Verify relation_category mapping
    print("\n4. Relation category mapping verification:")
    mapping_check = conn.execute(f"""
        SELECT
            rel_type,
            relation_category,
            COUNT(*) as count
        FROM read_parquet('{parquet_path}')
        GROUP BY rel_type, relation_category
        ORDER BY rel_type
    """).fetchall()

    # Check mapping consistency
    mapping_issues = []
    for rel_type, category, count in mapping_check:
        # Expected mapping rules
        if rel_type == 'SUPPLIER' and category != 'supplier':
            mapping_issues.append(f"SUPPLIER mapped to {category}")
        elif rel_type == 'CUSTOMER' and category != 'customer':
            mapping_issues.append(f"CUSTOMER mapped to {category}")
        elif rel_type == 'COMPETITOR' and category != 'competitor':
            mapping_issues.append(f"COMPETITOR mapped to {category}")
        elif rel_type.startswith('PARTNER') and category != 'partner':
            mapping_issues.append(f"{rel_type} mapped to {category}")

    if not mapping_issues:
        print("  ✓ All relation types correctly mapped")
    else:
        print("  ✗ Mapping issues:")
        for issue in mapping_issues:
            print(f"    {issue}")

    # Show distribution
    print("\n  Distribution:")
    for rel_type, category, count in mapping_check:
        print(f"    {rel_type} → {category}: {count:,}")

    # 5. Check year ranges
    print("\n5. Year ranges:")
    year_stats = conn.execute(f"""
        SELECT
            MIN(start_year) as min_start,
            MAX(start_year) as max_start,
            MIN(end_year) as min_end,
            MAX(end_year) as max_end
        FROM read_parquet('{parquet_path}')
        WHERE start_year IS NOT NULL
    """).fetchone()

    print(f"  start_year: {year_stats[0]} to {year_stats[1]}")
    print(f"  end_year: {year_stats[2]} to {year_stats[3]}")

    # Check that end_year max is <= 2025
    if year_stats[3] <= 2025:
        print(f"  ✓ end_year max is {year_stats[3]} (<= 2025)")
    else:
        print(f"  ✗ end_year max is {year_stats[3]} (> 2025)")

    # 6. Check missing values
    print("\n6. Missing values:")
    for col in actual_columns:
        null_count = conn.execute(f"""
            SELECT COUNT(*) FROM read_parquet('{parquet_path}')
            WHERE "{col}" IS NULL
        """).fetchone()[0]
        if null_count > 0:
            print(f"  {col}: {null_count:,} NULL values ({null_count/total_rows*100:.2f}%)")
        else:
            print(f"  {col}: No NULL values")

    # Check for empty strings in string columns
    string_cols = ['source_company_id', 'target_company_id', 'rel_type', 'relation_category']
    for col in string_cols:
        empty_count = conn.execute(f"""
            SELECT COUNT(*) FROM read_parquet('{parquet_path}')
            WHERE "{col}" = ''
        """).fetchone()[0]
        if empty_count > 0:
            print(f"  {col}: {empty_count:,} empty string values")

    # 7. Verify end_year=2025 count matches correction
    end_2025_count = conn.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{parquet_path}')
        WHERE end_year = 2025
    """).fetchone()[0]
    print(f"\n7. Rows with end_year = 2025: {end_2025_count:,}")

    # 8. Sample data
    print("\n8. Sample rows:")
    sample = conn.execute(f"""
        SELECT * FROM read_parquet('{parquet_path}')
        LIMIT 5
    """).fetchall()
    for row in sample:
        print(f"  {row}")

    conn.close()

    print("\n=== Verification Complete ===")

if __name__ == "__main__":
    verify_cleaned_dataset()