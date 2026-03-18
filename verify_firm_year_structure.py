import duckdb
import os

def verify_firm_year_structure():
    """Verify the firm-year structure dataset."""
    structure_parquet = "data/firm_year_structure.parquet"
    cn_sample_parquet = "data/relation_cn_sample.parquet"

    if not os.path.exists(structure_parquet):
        print(f"Error: {structure_parquet} not found")
        return

    print(f"Verifying {structure_parquet}")
    conn = duckdb.connect(database=':memory:')

    # 1. Check schema
    print("\n1. Schema:")
    schema = conn.execute(f"DESCRIBE SELECT * FROM read_parquet('{structure_parquet}')").fetchall()
    for col_name, col_type, _, _, _, _ in schema:
        print(f"  {col_name}: {col_type}")

    expected_columns = ['source_company_id', 'year', 'supplier_count', 'customer_count',
                       'competitor_count', 'partner_count', 'total_relation_count']
    actual_columns = [col[0] for col in schema]

    if set(actual_columns) == set(expected_columns):
        print("  ✓ All expected columns present")
    else:
        print(f"  ✗ Column mismatch")
        print(f"    Expected: {expected_columns}")
        print(f"    Actual: {actual_columns}")

    # 2. Check row count
    total_rows = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{structure_parquet}')").fetchone()[0]
    print(f"\n2. Total rows: {total_rows:,}")

    # 3. Check year range is 2010-2022
    year_range = conn.execute(f"""
        SELECT MIN(year), MAX(year) FROM read_parquet('{structure_parquet}')
    """).fetchone()
    print(f"3. Year range: {year_range[0]} to {year_range[1]}")
    if year_range[0] == 2010 and year_range[1] == 2022:
        print("  ✓ Year range is correct (2010-2022)")
    else:
        print(f"  ✗ Year range should be 2010-2022")

    # Check for any years outside 2010-2022
    bad_years = conn.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{structure_parquet}')
        WHERE year < 2010 OR year > 2022
    """).fetchone()[0]
    print(f"  Rows outside 2010-2022: {bad_years:,} (should be 0)")

    # 4. Check that total = sum of categories
    print("\n4. Verifying total_relation_count = sum of categories...")
    mismatch = conn.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{structure_parquet}')
        WHERE total_relation_count != (supplier_count + customer_count + competitor_count + partner_count)
    """).fetchone()[0]
    if mismatch == 0:
        print(f"  ✓ All rows have correct total")
    else:
        print(f"  ✗ {mismatch:,} rows have incorrect total")

    # 5. Check for negative counts
    print("\n5. Checking for negative counts...")
    negative_counts = conn.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{structure_parquet}')
        WHERE supplier_count < 0 OR customer_count < 0 OR competitor_count < 0 OR partner_count < 0
    """).fetchone()[0]
    if negative_counts == 0:
        print(f"  ✓ No negative counts")
    else:
        print(f"  ✗ {negative_counts:,} rows have negative counts")

    # 6. Sample verification: Pick a few firms and verify manually
    print("\n6. Sample verification (3 random firms):")

    # Get 3 random firms with data
    sample_firms = conn.execute(f"""
        SELECT DISTINCT source_company_id
        FROM read_parquet('{structure_parquet}')
        ORDER BY RANDOM()
        LIMIT 3
    """).fetchall()

    for firm_idx, (firm_id,) in enumerate(sample_firms, 1):
        print(f"\n   Firm {firm_idx}: {firm_id}")

        # Get structure data for this firm
        firm_data = conn.execute(f"""
            SELECT year, supplier_count, customer_count, competitor_count, partner_count, total_relation_count
            FROM read_parquet('{structure_parquet}')
            WHERE source_company_id = '{firm_id}'
            ORDER BY year
        """).fetchall()

        print(f"     Years with data: {len(firm_data)}")
        for year_data in firm_data:
            year, s, c, comp, p, total = year_data
            print(f"       Year {year}: S:{s}, C:{c}, Comp:{comp}, P:{p}, Total:{total}")

    # 7. Cross-check with original data for one firm-year
    print("\n7. Detailed cross-check for one firm-year...")

    # Pick a firm-year that has data
    test_case = conn.execute(f"""
        SELECT source_company_id, year, supplier_count, customer_count, competitor_count, partner_count
        FROM read_parquet('{structure_parquet}')
        WHERE supplier_count > 0 OR customer_count > 0 OR competitor_count > 0 OR partner_count > 0
        ORDER BY RANDOM()
        LIMIT 1
    """).fetchone()

    if test_case:
        firm_id, year, s_count, c_count, comp_count, p_count = test_case
        print(f"   Testing firm {firm_id}, year {year}:")
        print(f"     Structure counts: S:{s_count}, C:{c_count}, Comp:{comp_count}, P:{p_count}")

        # Query original data to verify
        # Count distinct targets by category for this firm-year
        verify_sql = f"""
        WITH adjusted_ranges AS (
            SELECT
                source_company_id,
                target_company_id,
                relation_category,
                GREATEST(start_year, 2010) as adj_start_year,
                LEAST(end_year, 2022) as adj_end_year
            FROM read_parquet('{cn_sample_parquet}')
            WHERE source_company_id = '{firm_id}'
                AND end_year >= 2010 AND start_year <= 2022
        ),
        year_expansion AS (
            SELECT
                source_company_id,
                target_company_id,
                relation_category,
                UNNEST(GENERATE_SERIES(adj_start_year, adj_end_year)) as year
            FROM adjusted_ranges
            WHERE adj_start_year <= adj_end_year
        )
        SELECT
            relation_category,
            COUNT(DISTINCT target_company_id) as count
        FROM year_expansion
        WHERE year = {year}
        GROUP BY relation_category
        ORDER BY relation_category
        """

        original_counts = conn.execute(verify_sql).fetchall()

        print(f"     Original counts from expansion:")
        computed_s = computed_c = computed_comp = computed_p = 0
        for category, count in original_counts:
            print(f"       {category}: {count}")
            if category == 'supplier':
                computed_s = count
            elif category == 'customer':
                computed_c = count
            elif category == 'competitor':
                computed_comp = count
            elif category == 'partner':
                computed_p = count

        # Compare
        if (s_count == computed_s and c_count == computed_c and
            comp_count == computed_comp and p_count == computed_p):
            print(f"     ✓ Counts match!")
        else:
            print(f"     ✗ Mismatch!")
            print(f"       Supplier: structure={s_count}, computed={computed_s}")
            print(f"       Customer: structure={c_count}, computed={computed_c}")
            print(f"       Competitor: structure={comp_count}, computed={computed_comp}")
            print(f"       Partner: structure={p_count}, computed={computed_p}")

    # 8. Summary statistics
    print("\n8. Summary statistics:")
    stats = conn.execute(f"""
        SELECT
            AVG(supplier_count) as avg_s,
            AVG(customer_count) as avg_c,
            AVG(competitor_count) as avg_comp,
            AVG(partner_count) as avg_p,
            AVG(total_relation_count) as avg_total,
            SUM(supplier_count) as sum_s,
            SUM(customer_count) as sum_c,
            SUM(competitor_count) as sum_comp,
            SUM(partner_count) as sum_p,
            SUM(total_relation_count) as sum_total
        FROM read_parquet('{structure_parquet}')
    """).fetchone()

    print(f"   Averages: S:{stats[0]:.2f}, C:{stats[1]:.2f}, Comp:{stats[2]:.2f}, P:{stats[3]:.2f}, Total:{stats[4]:.2f}")
    print(f"   Totals: S:{stats[5]:,}, C:{stats[6]:,}, Comp:{stats[7]:,}, P:{stats[8]:,}, Total:{stats[9]:,}")

    conn.close()
    print("\nVerification complete.")

if __name__ == "__main__":
    verify_firm_year_structure()