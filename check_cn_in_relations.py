import duckdb

def check_cn_companies_in_relations():
    """
    Check how many Chinese companies appear in the relation dataset.
    """
    cn_parquet = "data/company_cn.parquet"
    relation_parquet = "data/relation_clean.parquet"

    print("Checking Chinese companies in relation dataset...")
    conn = duckdb.connect(database=':memory:')

    # Count unique Chinese companies
    cn_count = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{cn_parquet}')").fetchone()[0]
    print(f"Total unique Chinese companies: {cn_count:,}")

    # Count unique source companies in relations
    source_count = conn.execute(f"""
        SELECT COUNT(DISTINCT source_company_id)
        FROM read_parquet('{relation_parquet}')
    """).fetchone()[0]
    print(f"Unique source companies in relations: {source_count:,}")

    # Count unique target companies in relations
    target_count = conn.execute(f"""
        SELECT COUNT(DISTINCT target_company_id)
        FROM read_parquet('{relation_parquet}')
    """).fetchone()[0]
    print(f"Unique target companies in relations: {target_count:,}")

    # Check intersection: Chinese companies as source
    cn_as_source = conn.execute(f"""
        SELECT COUNT(DISTINCT r.source_company_id)
        FROM read_parquet('{relation_parquet}') r
        INNER JOIN read_parquet('{cn_parquet}') c
        ON r.source_company_id = c.company_id
    """).fetchone()[0]
    print(f"\nChinese companies appearing as SOURCE in relations: {cn_as_source:,}")

    # Check intersection: Chinese companies as target
    cn_as_target = conn.execute(f"""
        SELECT COUNT(DISTINCT r.target_company_id)
        FROM read_parquet('{relation_parquet}') r
        INNER JOIN read_parquet('{cn_parquet}') c
        ON r.target_company_id = c.company_id
    """).fetchone()[0]
    print(f"Chinese companies appearing as TARGET in relations: {cn_as_target:,}")

    # Check both sides (unique Chinese companies in relations)
    cn_in_relations = conn.execute(f"""
        SELECT COUNT(DISTINCT company_id)
        FROM (
            SELECT r.source_company_id as company_id
            FROM read_parquet('{relation_parquet}') r
            INNER JOIN read_parquet('{cn_parquet}') c
            ON r.source_company_id = c.company_id
            UNION
            SELECT r.target_company_id as company_id
            FROM read_parquet('{relation_parquet}') r
            INNER JOIN read_parquet('{cn_parquet}') c
            ON r.target_company_id = c.company_id
        )
    """).fetchone()[0]
    print(f"Unique Chinese companies in relations (either side): {cn_in_relations:,}")

    # Sample of Chinese companies in relations
    print("\nSample of Chinese companies in relations:")
    sample = conn.execute(f"""
        SELECT DISTINCT r.source_company_id as company_id, 'source' as role
        FROM read_parquet('{relation_parquet}') r
        INNER JOIN read_parquet('{cn_parquet}') c
        ON r.source_company_id = c.company_id
        UNION
        SELECT DISTINCT r.target_company_id as company_id, 'target' as role
        FROM read_parquet('{relation_parquet}') r
        INNER JOIN read_parquet('{cn_parquet}') c
        ON r.target_company_id = c.company_id
        ORDER BY CAST(company_id AS INTEGER)
        LIMIT 10
    """).fetchall()

    for i, (company_id, role) in enumerate(sample, 1):
        print(f"  {i:2d}. {company_id} ({role})")

    conn.close()

if __name__ == "__main__":
    check_cn_companies_in_relations()