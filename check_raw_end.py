import pyreadstat
import pandas as pd

file_path = "data/relation.dta"
chunksize = 10000

print(f"Checking raw end_ values in {file_path}")

reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, file_path, chunksize=chunksize)

# Look for end_ containing 4000
sample_rows = []
count_4000 = 0
total_rows = 0

for chunk_idx, (df, meta) in enumerate(reader):
    total_rows += len(df)

    # Check for end_ containing 4000
    mask = df['end_'].astype(str).str.contains('4000')
    if mask.any():
        count_4000 += mask.sum()
        # Get sample rows
        sample = df.loc[mask, ['source_company_id', 'target_company_id', 'rel_type', 'start_', 'end_']].head(5)
        sample_rows.append(sample)

    if chunk_idx >= 10:  # Check first 10 chunks only
        break

print(f"Total rows examined: {total_rows:,}")
print(f"Rows with end_ containing '4000': {count_4000:,}")

if sample_rows:
    sample_df = pd.concat(sample_rows).drop_duplicates()
    print("\nSample rows with end_ containing '4000':")
    print(sample_df.to_string())

# Also check unique end_ values in sample
print("\nUnique end_ values in first chunk:")
reader2 = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, file_path, chunksize=chunksize)
df_first, _ = next(reader2)
unique_ends = df_first['end_'].unique()
print(f"Number of unique end_ values: {len(unique_ends)}")
print("First 20 unique values:")
for val in list(unique_ends)[:20]:
    print(f"  '{val}'")