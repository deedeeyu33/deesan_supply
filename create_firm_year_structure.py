import duckdb
import os
import time

def create_firm_year_structure():
    """
    Create firm-year structure from CN relations.
    Steps:
    1. Restrict year expansion to 2010–2022 only:
       Generate year values as intersection of [start_year, end_year] and [2010, 2022]
    2. Expand data using generate_series(start_year, end_year), limited to 2010–2022
    3. For each (source_company_id, year, relation_category):
       Count DISTINCT target_company_id
    4. Pivot to wide format:
       - supplier_count
       - customer_count
       - competitor_count
       - partner_count
    5. Compute total_relation_count = sum of all categories
    6. Save as data/firm_year_structure.parquet
    """
    input_parquet = "data/relation_cn_sample.parquet"
    output_parquet = "data/firm_year_structure.parquet"

    print("Creating firm-year structure...")
    print(f"Input: {input_parquet}")
    print(f"Output: {output_parquet}")

    # Connect to DuckDB
    conn = duckdb.connect(database=':memory:')
    start_time = time.time()

    # Step 1 & 2: Expand years with intersection [2010, 2022]
    print("\n1. Expanding year ranges (2010-2022 only)...")

    # First, compute adjusted start and end years for expansion
    # We need to intersect [start_year, end_year] with [2010, 2022]
    create_expanded_sql = """
    CREATE TEMP TABLE expanded_years AS
    WITH adjusted_ranges AS (
        SELECT
            source_company_id,
            target_company_id,
            relation_category,
            -- Compute intersection with [2010, 2022]
            GREATEST(start_year, 2010) as adj_start_year,
            LEAST(end_year, 2022) as adj_end_year
        FROM read_parquet($input_parquet)
        WHERE end_year >= 2010 AND start_year <= 2022  -- Only rows that intersect [2010, 2022]
    ),
    year_expansion AS (
        SELECT
            source_company_id,
            target_company_id,
            relation_category,
            UNNEST(GENERATE_SERIES(adj_start_year, adj_end_year)) as year
        FROM adjusted_ranges
        WHERE adj_start_year <= adj_end_year  -- Valid intersection
    )
    SELECT * FROM year_expansion;
    """

    conn.execute(create_expanded_sql, {'input_parquet': input_parquet})

    expand_time = time.time() - start_time
    print(f"   Year expansion completed in {expand_time:.2f} seconds")

    # Check counts
    expanded_count = conn.execute("SELECT COUNT(*) FROM expanded_years").fetchone()[0]
    # Use tuple syntax for DISTINCT on multiple columns
    unique_source_years = conn.execute("SELECT COUNT(DISTINCT (source_company_id, year)) FROM expanded_years").fetchone()[0]
    print(f"   Expanded rows: {expanded_count:,}")
    print(f"   Unique (source, year) pairs: {unique_source_years:,}")

    # Step 3: Count distinct target companies per (source, year, category)
    print("\n2. Counting distinct target companies per category...")

    create_counts_sql = """
    CREATE TEMP TABLE category_counts AS
    SELECT
        source_company_id,
        year,
        relation_category,
        COUNT(DISTINCT target_company_id) as target_count
    FROM expanded_years
    GROUP BY source_company_id, year, relation_category;
    """

    conn.execute(create_counts_sql)

    count_time = time.time() - start_time - expand_time
    print(f"   Distinct counting completed in {count_time:.2f} seconds")

    # Step 4 & 5: Pivot to wide format and compute totals
    print("\n3. Pivoting to wide format and computing totals...")

    create_pivot_sql = """
    CREATE TEMP TABLE firm_year_structure AS
    WITH pivot_base AS (
        SELECT
            source_company_id,
            year,
            -- Use conditional aggregation for pivoting
            COALESCE(SUM(CASE WHEN relation_category = 'supplier' THEN target_count ELSE 0 END), 0) as supplier_count,
            COALESCE(SUM(CASE WHEN relation_category = 'customer' THEN target_count ELSE 0 END), 0) as customer_count,
            COALESCE(SUM(CASE WHEN relation_category = 'competitor' THEN target_count ELSE 0 END), 0) as competitor_count,
            COALESCE(SUM(CASE WHEN relation_category = 'partner' THEN target_count ELSE 0 END), 0) as partner_count
        FROM category_counts
        GROUP BY source_company_id, year
    )
    SELECT
        source_company_id,
        year,
        supplier_count,
        customer_count,
        competitor_count,
        partner_count,
        (supplier_count + customer_count + competitor_count + partner_count) as total_relation_count
    FROM pivot_base
    ORDER BY source_company_id, year;
    """

    conn.execute(create_pivot_sql)

    pivot_time = time.time() - start_time - expand_time - count_time
    print(f"   Pivoting completed in {pivot_time:.2f} seconds")

    # Get statistics
    print("\n4. Computing statistics...")

    # Count rows
    result_count = conn.execute("SELECT COUNT(*) FROM firm_year_structure").fetchone()[0]
    print(f"   Result rows: {result_count:,}")

    # Count unique firms
    unique_firms = conn.execute("SELECT COUNT(DISTINCT source_company_id) FROM firm_year_structure").fetchone()[0]
    print(f"   Unique firms: {unique_firms:,}")

    # Year range
    year_range = conn.execute("SELECT MIN(year), MAX(year) FROM firm_year_structure").fetchone()
    print(f"   Year range: {year_range[0]} to {year_range[1]}")

    # Summary statistics
    stats_sql = """
    SELECT
        AVG(supplier_count) as avg_supplier,
        AVG(customer_count) as avg_customer,
        AVG(competitor_count) as avg_competitor,
        AVG(partner_count) as avg_partner,
        AVG(total_relation_count) as avg_total,
        SUM(supplier_count) as sum_supplier,
        SUM(customer_count) as sum_customer,
        SUM(competitor_count) as sum_competitor,
        SUM(partner_count) as sum_partner,
        SUM(total_relation_count) as sum_total
    FROM firm_year_structure
    """
    stats = conn.execute(stats_sql).fetchone()

    print(f"\n   Average counts per firm-year:")
    print(f"     Supplier: {stats[0]:.2f}")
    print(f"     Customer: {stats[1]:.2f}")
    print(f"     Competitor: {stats[2]:.2f}")
    print(f"     Partner: {stats[3]:.2f}")
    print(f"     Total: {stats[4]:.2f}")

    print(f"\n   Total counts across all firm-years:")
    print(f"     Supplier: {stats[5]:,}")
    print(f"     Customer: {stats[6]:,}")
    print(f"     Competitor: {stats[7]:,}")
    print(f"     Partner: {stats[8]:,}")
    print(f"     Total: {stats[9]:,}")

    # Distribution of years per firm
    years_per_firm = conn.execute("""
        SELECT
            years_per_firm,
            COUNT(*) as firm_count
        FROM (
            SELECT
                source_company_id,
                COUNT(DISTINCT year) as years_per_firm
            FROM firm_year_structure
            GROUP BY source_company_id
        ) t
        GROUP BY years_per_firm
        ORDER BY years_per_firm
    """).fetchall()

    print(f"\n   Years per firm distribution:")
    for years, count in years_per_firm:
        print(f"     {years} year(s): {count:,} firms")

    # Step 6: Save to parquet
    print(f"\n5. Saving to {output_parquet}...")
    save_start = time.time()

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_parquet), exist_ok=True)

    # Export to parquet
    conn.execute(f"""
        COPY firm_year_structure TO '{output_parquet}' (FORMAT PARQUET, COMPRESSION 'ZSTD');
    """)

    save_time = time.time() - save_start
    print(f"   Saved in {save_time:.2f} seconds")

    # Check file size
    if os.path.exists(output_parquet):
        size_bytes = os.path.getsize(output_parquet)
        size_mb = size_bytes / (1024 * 1024)
        print(f"   Output file size: {size_mb:.2f} MB")

    # Sample data
    print("\n6. Sample of firm-year structure (first 10 rows):")
    sample = conn.execute("""
        SELECT *
        FROM firm_year_structure
        ORDER BY source_company_id, year
        LIMIT 10
    """).fetchall()

    for i, row in enumerate(sample, 1):
        source_id, year, s, c, comp, p, total = row
        print(f"     {i:2d}. Firm: {source_id}, Year: {year}, S:{s}, C:{c}, Comp:{comp}, P:{p}, Total:{total}")

    total_time = time.time() - start_time
    print(f"\n=== Processing Summary ===")
    print(f"Total processing time: {total_time:.2f} seconds")
    print(f"Result rows: {result_count:,}")
    print(f"Unique firms: {unique_firms:,}")
    print(f"Year range: {year_range[0]}-{year_range[1]}")
    print(f"Output saved to: {output_parquet}")

    conn.close()

    return {
        'result_rows': result_count,
        'unique_firms': unique_firms,
        'year_range': (year_range[0], year_range[1]),
        'avg_counts': {
            'supplier': stats[0],
            'customer': stats[1],
            'competitor': stats[2],
            'partner': stats[3],
            'total': stats[4]
        }
    }

if __name__ == "__main__":
    results = create_firm_year_structure()
    print(f"\n=== Final Results ===")
    print(f"Result rows: {results['result_rows']:,}")
    print(f"Unique firms: {results['unique_firms']:,}")
    print(f"Year range: {results['year_range'][0]}-{results['year_range'][1]}")