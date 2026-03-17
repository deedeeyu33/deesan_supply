import pyreadstat
import pandas as pd

# Test if pyreadstat supports chunk reading
file_path = "data/relation.dta"
chunksize = 10000

print("Testing chunk reading...")
reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, file_path, chunksize=chunksize)
try:
    for i, (df, meta) in enumerate(reader):
        print(f"Chunk {i+1}: {len(df)} rows")
        print("Columns:", df.columns.tolist())
        print(df[['source_company_id', 'target_company_id', 'rel_type', 'start_', 'end_']].head())
        if i >= 1:
            break
except Exception as e:
    print(f"Error: {e}")
    print("Trying alternative approach...")