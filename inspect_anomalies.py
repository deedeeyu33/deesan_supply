import duckdb
import pandas as pd

parquet_path = "data/relation_clean.parquet"

print(f"Inspecting {parquet_path}")
conn = duckdb.connect(database=':memory:')

# Query for anomalous end_year
query = """
SELECT
    rel_type,
    start_year,
    end_year,
    COUNT(*) as count
FROM read_parquet(?)
WHERE end_year > 2025
GROUP BY rel_type, start_year, end_year
ORDER BY end_year DESC, count DESC
LIMIT 20;
"""

results = conn.execute(query, [parquet_path]).fetchall()
print("\nRows with end_year > 2025:")
for row in results:
    print(f"  {row}")

# Check min/max years
query2 = """
SELECT
    MIN(start_year) as min_start,
    MAX(start_year) as max_start,
    MIN(end_year) as min_end,
    MAX(end_year) as max_end,
    COUNT(*) as total_rows
FROM read_parquet(?);
"""
stats = conn.execute(query2, [parquet_path]).fetchone()
print(f"\nYear statistics:")
print(f"  start_year: {stats[0]} to {stats[1]}")
print(f"  end_year: {stats[2]} to {stats[3]}")
print(f"  total_rows: {stats[4]:,}")

# Check distribution of end_year > 2025
query3 = """
SELECT
    end_year,
    COUNT(*) as count
FROM read_parquet(?)
WHERE end_year > 2025
GROUP BY end_year
ORDER BY end_year DESC;
"""
anomalies = conn.execute(query3, [parquet_path]).fetchall()
print(f"\nEnd_year values > 2025:")
for year, count in anomalies:
    print(f"  {year}: {count:,}")

# Sample some rows with extreme end_year
query4 = """
SELECT
    source_company_id,
    target_company_id,
    rel_type,
    start_year,
    end_year
FROM read_parquet(?)
WHERE end_year >= 3000
LIMIT 10;
"""
extreme = conn.execute(query4, [parquet_path]).fetchall()
if extreme:
    print(f"\nSample rows with end_year >= 3000:")
    for row in extreme:
        print(f"  {row}")

conn.close()