import duckdb
import os
import time

def analyze_tickers():
    """
    Analyze ticker information for relation_cn_sample.
    Steps:
    1. Create company_id -> ticker mapping from company.dta
    2. Join with relation_cn_sample to get source and target tickers
    3. Perform requested analysis
    """
    import pyreadstat
    import pandas as pd

    company_dta_path = "data/company.dta"
    relation_parquet = "data/relation_cn_sample.parquet"
    ticker_parquet = "data/company_tickers.parquet"

    print("Analyzing ticker information...")
    print(f"Company data: {company_dta_path}")
    print(f"Relations: {relation_parquet}")

    start_time = time.time()

    # Step 1: Create company_id -> ticker mapping
    # Only create if doesn't exist or is stale
    if not os.path.exists(ticker_parquet) or (
        os.path.getmtime(ticker_parquet) < os.path.getmtime(company_dta_path)
    ):
        print("\n1. Creating company_id -> ticker mapping...")

        chunksize = 50000
        unique_mapping = {}

        print(f"   Reading {company_dta_path} in chunks of {chunksize}...")

        reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, company_dta_path,
                                               chunksize=chunksize,
                                               usecols=['company_id', 'ticker'])

        total_rows = 0
        for chunk_idx, (df, meta) in enumerate(reader):
            total_rows += len(df)

            # Process chunk: keep only rows with non-null company_id and ticker
            if 'company_id' in df.columns and 'ticker' in df.columns:
                # Convert to string
                df['company_id'] = df['company_id'].astype(str)
                df['ticker'] = df['ticker'].astype(str)

                # Filter out empty/missing tickers
                mask = (df['ticker'].notna()) & (df['ticker'] != '')
                df_valid = df[mask]

                # Update mapping (last value wins for duplicates)
                for _, row in df_valid.iterrows():
                    unique_mapping[row['company_id']] = row['ticker']

            if chunk_idx % 10 == 0 and chunk_idx > 0:
                print(f"     Processed {chunk_idx} chunks, {total_rows:,} rows, "
                      f"{len(unique_mapping):,} unique mappings")

        print(f"   Finished: {total_rows:,} total rows, {len(unique_mapping):,} unique company_id->ticker mappings")

        # Save to parquet
        print(f"   Saving to {ticker_parquet}...")
        df_mapping = pd.DataFrame({
            'company_id': list(unique_mapping.keys()),
            'ticker': list(unique_mapping.values())
        })
        os.makedirs(os.path.dirname(ticker_parquet), exist_ok=True)
        df_mapping.to_parquet(ticker_parquet, index=False, compression='zstd')

        size_mb = os.path.getsize(ticker_parquet) / (1024 * 1024)
        print(f"   Saved {len(df_mapping):,} rows, {size_mb:.2f} MB")
    else:
        print("\n1. Using existing company_tickers.parquet...")
        # Load count from parquet
        conn_temp = duckdb.connect(database=':memory:')
        count = conn_temp.execute(f"SELECT COUNT(*) FROM read_parquet('{ticker_parquet}')").fetchone()[0]
        conn_temp.close()
        print(f"   {count:,} company_id->ticker mappings available")

    mapping_time = time.time() - start_time
    print(f"   Mapping creation time: {mapping_time:.2f} seconds")

    # Step 2: Join with relations and analyze
    print("\n2. Joining with relations and analyzing tickers...")

    conn = duckdb.connect(database=':memory:')

    # Create joined view
    join_sql = f"""
    CREATE TEMP VIEW relations_with_tickers AS
    SELECT
        r.*,
        s.ticker as source_ticker,
        t.ticker as target_ticker
    FROM read_parquet('{relation_parquet}') r
    LEFT JOIN read_parquet('{ticker_parquet}') s
        ON r.source_company_id = s.company_id
    LEFT JOIN read_parquet('{ticker_parquet}') t
        ON r.target_company_id = t.company_id;
    """

    conn.execute(join_sql)

    # Step 1: Show sample values (non-null only)
    print("\nStep 1: Sample values (non-null tickers only, limit 20)")
    print("-" * 60)

    sample_sql = """
    SELECT
        source_company_id,
        source_ticker,
        target_company_id,
        target_ticker
    FROM relations_with_tickers
    WHERE (source_ticker IS NOT NULL AND source_ticker != '')
       OR (target_ticker IS NOT NULL AND target_ticker != '')
    LIMIT 20;
    """

    sample = conn.execute(sample_sql).fetchall()

    print("Row | Source ID     | Source Ticker | Target ID     | Target Ticker")
    print("----|--------------|---------------|---------------|---------------")
    for i, row in enumerate(sample, 1):
        source_id, source_ticker, target_id, target_ticker = row
        source_ticker_display = source_ticker if source_ticker and source_ticker != '' else '(empty)'
        target_ticker_display = target_ticker if target_ticker and target_ticker != '' else '(empty)'
        print(f"{i:3d} | {source_id:12} | {source_ticker_display:13} | {target_id:12} | {target_ticker_display}")

    # Step 2: Show distinct formats
    print("\n\nStep 2: Distinct ticker formats")
    print("-" * 60)

    # Analyze source tickers
    print("\nSOURCE ticker analysis:")
    source_analysis_sql = """
    WITH source_tickers AS (
        SELECT DISTINCT source_ticker
        FROM relations_with_tickers
        WHERE source_ticker IS NOT NULL AND source_ticker != ''
    )
    SELECT
        source_ticker,
        LENGTH(source_ticker) as ticker_length,
        CASE WHEN source_ticker LIKE '%.%' THEN 1 ELSE 0 END as has_dot,
        CASE WHEN source_ticker LIKE '%.SZ' OR source_ticker LIKE '%.SH'
              OR source_ticker LIKE '%.BJ' THEN 1 ELSE 0 END as has_china_suffix
    FROM source_tickers
    ORDER BY ticker_length, source_ticker
    LIMIT 30;
    """

    source_analysis = conn.execute(source_analysis_sql).fetchall()

    print("Ticker         | Length | Has Dot | China Suffix")
    print("---------------|--------|---------|-------------")
    for ticker, length, has_dot, has_suffix in source_analysis:
        print(f"{ticker:14} | {length:6} | {has_dot:7} | {has_suffix:11}")

    # Analyze target tickers
    print("\n\nTARGET ticker analysis:")
    target_analysis_sql = """
    WITH target_tickers AS (
        SELECT DISTINCT target_ticker
        FROM relations_with_tickers
        WHERE target_ticker IS NOT NULL AND target_ticker != ''
    )
    SELECT
        target_ticker,
        LENGTH(target_ticker) as ticker_length,
        CASE WHEN target_ticker LIKE '%.%' THEN 1 ELSE 0 END as has_dot,
        CASE WHEN target_ticker LIKE '%.SZ' OR target_ticker LIKE '%.SH'
              OR target_ticker LIKE '%.BJ' THEN 1 ELSE 0 END as has_china_suffix
    FROM target_tickers
    ORDER BY ticker_length, target_ticker
    LIMIT 30;
    """

    target_analysis = conn.execute(target_analysis_sql).fetchall()

    print("Ticker         | Length | Has Dot | China Suffix")
    print("---------------|--------|---------|-------------")
    for ticker, length, has_dot, has_suffix in target_analysis:
        print(f"{ticker:14} | {length:6} | {has_dot:7} | {has_suffix:11}")

    # Step 3: Count non-null tickers
    print("\n\nStep 3: Count non-null tickers")
    print("-" * 60)

    count_sql = """
    SELECT
        COUNT(DISTINCT source_company_id) as total_source_companies,
        COUNT(DISTINCT CASE WHEN source_ticker IS NOT NULL AND source_ticker != ''
                      THEN source_company_id END) as sources_with_ticker,
        COUNT(DISTINCT target_company_id) as total_target_companies,
        COUNT(DISTINCT CASE WHEN target_ticker IS NOT NULL AND target_ticker != ''
                      THEN target_company_id END) as targets_with_ticker,
        COUNT(*) as total_relation_rows,
        COUNT(CASE WHEN source_ticker IS NOT NULL AND source_ticker != '' THEN 1 END)
          as rows_with_source_ticker,
        COUNT(CASE WHEN target_ticker IS NOT NULL AND target_ticker != '' THEN 1 END)
          as rows_with_target_ticker
    FROM relations_with_tickers;
    """

    counts = conn.execute(count_sql).fetchone()

    total_source, sources_with_ticker, total_target, targets_with_ticker, \
    total_rows, rows_source_ticker, rows_target_ticker = counts

    print(f"Source companies: {total_source:,} total, {sources_with_ticker:,} with ticker "
          f"({sources_with_ticker/total_source*100:.1f}%)")
    print(f"Target companies: {total_target:,} total, {targets_with_ticker:,} with ticker "
          f"({targets_with_ticker/total_target*100:.1f}%)")
    print(f"Relation rows: {total_rows:,} total")
    print(f"  Rows with source ticker: {rows_source_ticker:,} ({rows_source_ticker/total_rows*100:.1f}%)")
    print(f"  Rows with target ticker: {rows_target_ticker:,} ({rows_target_ticker/total_rows*100:.1f}%)")

    # Step 4: Show 20 distinct ticker examples from TARGET_ticker
    print("\n\nStep 4: 20 distinct ticker examples from TARGET_ticker")
    print("-" * 60)

    distinct_target_sql = """
    SELECT DISTINCT target_ticker
    FROM relations_with_tickers
    WHERE target_ticker IS NOT NULL AND target_ticker != ''
    ORDER BY target_ticker
    LIMIT 20;
    """

    distinct_targets = conn.execute(distinct_target_sql).fetchall()

    print("Distinct target tickers:")
    for i, (ticker,) in enumerate(distinct_targets, 1):
        print(f"  {i:2d}. {ticker}")

    # Additional analysis: ticker length distribution
    print("\n\nAdditional analysis: Ticker length distribution")
    print("-" * 60)

    length_sql = """
    WITH all_tickers AS (
        SELECT source_ticker as ticker FROM relations_with_tickers
        WHERE source_ticker IS NOT NULL AND source_ticker != ''
        UNION ALL
        SELECT target_ticker as ticker FROM relations_with_tickers
        WHERE target_ticker IS NOT NULL AND target_ticker != ''
    )
    SELECT
        LENGTH(ticker) as ticker_length,
        COUNT(*) as count,
        ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM all_tickers), 2) as percentage
    FROM all_tickers
    GROUP BY ticker_length
    ORDER BY ticker_length;
    """

    length_dist = conn.execute(length_sql).fetchall()

    print("Length | Count   | Percentage")
    print("-------|---------|-----------")
    for length, count, pct in length_dist:
        print(f"{length:6} | {count:7,} | {pct:9}%")

    conn.close()

    total_time = time.time() - start_time
    print(f"\n\nTotal analysis time: {total_time:.2f} seconds")

if __name__ == "__main__":
    analyze_tickers()