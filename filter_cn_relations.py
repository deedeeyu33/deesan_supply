import duckdb
import os
import time

def filter_cn_relations():
    """
    Filter relations for Chinese companies using DuckDB.
    Steps:
    1. Load company_cn.parquet and extract unique company_id list
    2. Filter relation_clean.parquet with:
       - start_year <= 2022
       - end_year >= 2010
    3. Keep only rows where source_company_id is in the China company list
    4. Show statistics:
       - number of unique source_company_id
       - total number of rows
       - distribution of relation_category
    5. Save as data/relation_cn_sample.parquet
    """
    cn_parquet = "data/company_cn.parquet"
    relation_parquet = "data/relation_clean.parquet"
    output_parquet = "data/relation_cn_sample.parquet"

    print("Filtering relations for Chinese companies...")
    print(f"CN companies: {cn_parquet}")
    print(f"Relations: {relation_parquet}")
    print(f"Output: {output_parquet}")

    # Connect to DuckDB
    conn = duckdb.connect(database=':memory:')
    start_time = time.time()

    # Step 1: Load Chinese companies
    print("\n1. Loading Chinese companies...")
    cn_companies = conn.execute(f"""
        SELECT DISTINCT company_id
        FROM read_parquet('{cn_parquet}')
    """).fetchall()
    cn_count = len(cn_companies)
    print(f"   Loaded {cn_count:,} unique Chinese companies")

    # Step 2: Filter relations and join with CN companies
    print("\n2. Filtering relations (2010-2022) and joining with CN companies...")

    # Create a temporary table for the filtered results
    create_temp_table_sql = f"""
    CREATE TEMP TABLE cn_relations_filtered AS
    SELECT
        r.source_company_id,
        r.target_company_id,
        r.rel_type,
        r.relation_category,
        r.start_year,
        r.end_year
    FROM read_parquet('{relation_parquet}') r
    INNER JOIN read_parquet('{cn_parquet}') c
        ON r.source_company_id = c.company_id
    WHERE r.start_year <= 2022
        AND r.end_year >= 2010
        AND r.source_company_id IS NOT NULL
        AND r.target_company_id IS NOT NULL;
    """
    conn.execute(create_temp_table_sql)

    filter_time = time.time() - start_time
    print(f"   Filtering completed in {filter_time:.2f} seconds")

    # Step 3: Get statistics
    print("\n3. Computing statistics...")

    # Count unique source companies
    unique_source_sql = """
    SELECT COUNT(DISTINCT source_company_id)
    FROM cn_relations_filtered
    """
    unique_source_result = conn.execute(unique_source_sql).fetchone()
    unique_source_count = unique_source_result[0]

    # Total rows
    total_rows_sql = "SELECT COUNT(*) FROM cn_relations_filtered"
    total_rows_result = conn.execute(total_rows_sql).fetchone()
    total_rows = total_rows_result[0]

    # Distribution of relation_category
    category_dist_sql = """
    SELECT
        relation_category,
        COUNT(*) as count,
        ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM cn_relations_filtered), 2) as percentage
    FROM cn_relations_filtered
    GROUP BY relation_category
    ORDER BY count DESC
    """
    category_results = conn.execute(category_dist_sql).fetchall()

    # Distribution of rel_type
    reltype_dist_sql = """
    SELECT
        rel_type,
        COUNT(*) as count,
        ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM cn_relations_filtered), 2) as percentage
    FROM cn_relations_filtered
    GROUP BY rel_type
    ORDER BY count DESC
    """
    reltype_results = conn.execute(reltype_dist_sql).fetchall()

    # Year ranges in filtered data
    year_stats_sql = """
    SELECT
        MIN(start_year) as min_start,
        MAX(start_year) as max_start,
        MIN(end_year) as min_end,
        MAX(end_year) as max_end
    FROM cn_relations_filtered
    """
    year_stats = conn.execute(year_stats_sql).fetchone()

    print(f"   Unique source companies (Chinese): {unique_source_count:,}")
    print(f"   Total rows: {total_rows:,}")
    print(f"   Year ranges: start_year [{year_stats[0]}, {year_stats[1]}], end_year [{year_stats[2]}, {year_stats[3]}]")

    print("\n   Relation category distribution:")
    for category, count, pct in category_results:
        print(f"     {category}: {count:,} ({pct}%)")

    print("\n   Relation type distribution:")
    for rel_type, count, pct in reltype_results:
        print(f"     {rel_type}: {count:,} ({pct}%)")

    # Step 4: Save to parquet
    print(f"\n4. Saving to {output_parquet}...")
    save_start = time.time()

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_parquet), exist_ok=True)

    # Export to parquet
    conn.execute(f"""
        COPY cn_relations_filtered TO '{output_parquet}' (FORMAT PARQUET, COMPRESSION 'ZSTD');
    """)

    save_time = time.time() - save_start
    print(f"   Saved in {save_time:.2f} seconds")

    # Check file size
    if os.path.exists(output_parquet):
        size_bytes = os.path.getsize(output_parquet)
        size_mb = size_bytes / (1024 * 1024)
        print(f"   Output file size: {size_mb:.2f} MB")

    # Step 5: Additional analysis - sample of target countries (if we had target company country info)
    print("\n5. Additional analysis:")

    # Sample some rows
    sample_sql = """
    SELECT *
    FROM cn_relations_filtered
    ORDER BY source_company_id, start_year
    LIMIT 10
    """
    sample_rows = conn.execute(sample_sql).fetchall()

    print("   Sample rows:")
    for i, row in enumerate(sample_rows, 1):
        source_id, target_id, rel_type, category, start_year, end_year = row
        print(f"     {i:2d}. Source: {source_id}, Target: {target_id}, {category} ({rel_type}), Years: {start_year}-{end_year}")

    # Check how many Chinese companies have relations
    cn_with_relations_sql = f"""
    SELECT COUNT(DISTINCT c.company_id) as cn_with_relations,
           ROUND(COUNT(DISTINCT c.company_id) * 100.0 / {cn_count}, 2) as percentage
    FROM read_parquet('{cn_parquet}') c
    INNER JOIN cn_relations_filtered r ON c.company_id = r.source_company_id
    """
    cn_with_relations_result = conn.execute(cn_with_relations_sql).fetchone()
    cn_with_relations = cn_with_relations_result[0]
    cn_percentage = cn_with_relations_result[1]

    print(f"\n   Chinese companies with outgoing relations: {cn_with_relations:,} ({cn_percentage}% of all Chinese companies)")

    total_time = time.time() - start_time
    print(f"\n=== Processing Summary ===")
    print(f"Total processing time: {total_time:.2f} seconds")
    print(f"Unique Chinese source companies: {unique_source_count:,}")
    print(f"Total relation rows: {total_rows:,}")
    print(f"Output saved to: {output_parquet}")

    conn.close()

    # Return key statistics
    return {
        'unique_source_count': unique_source_count,
        'total_rows': total_rows,
        'category_distribution': [(cat, cnt, pct) for cat, cnt, pct in category_results],
        'year_range': {
            'start_min': year_stats[0],
            'start_max': year_stats[1],
            'end_min': year_stats[2],
            'end_max': year_stats[3]
        }
    }

if __name__ == "__main__":
    results = filter_cn_relations()
    print(f"\n=== Final Results ===")
    print(f"Number of unique source_company_id: {results['unique_source_count']:,}")
    print(f"Total number of rows: {results['total_rows']:,}")