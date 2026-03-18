import pyreadstat
import pandas as pd

file_path = "data/company.dta"
chunksize = 10000

print("Checking identifier columns in company.dta (first 20,000 rows)...")

reader = pyreadstat.read_file_in_chunks(pyreadstat.read_dta, file_path, chunksize=chunksize)

df_sample = None
for chunk_idx, (df, meta) in enumerate(reader):
    if chunk_idx == 0:
        df_sample = df.head(1000)  # First 1000 rows from first chunk
        break

if df_sample is not None:
    print(f"Sample size: {len(df_sample)} rows")

    # Check relationship between id and company_id
    print("\n1. Comparison of id vs company_id:")
    if 'id' in df_sample.columns and 'company_id' in df_sample.columns:
        # Check if they are equal
        match = (df_sample['id'] == df_sample['company_id']).all()
        print(f"   All values match: {match}")

        if not match:
            mismatch = df_sample[df_sample['id'] != df_sample['company_id']]
            print(f"   Mismatch count: {len(mismatch)}")
            print("   Sample mismatches:")
            print(mismatch[['id', 'company_id']].head())

    # Check if id is unique per company (within time periods)
    print("\n2. Identifier uniqueness:")
    print(f"   Unique id values: {df_sample['id'].nunique()}")
    print(f"   Unique company_id values: {df_sample['company_id'].nunique()}")

    # Check if same id appears with different names over time
    print("\n3. Name changes for same id:")
    id_groups = df_sample.groupby('id')['name'].nunique()
    multi_name_ids = id_groups[id_groups > 1]
    print(f"   IDs with multiple names: {len(multi_name_ids)}")
    if len(multi_name_ids) > 0:
        print("   Examples:")
        for idx in multi_name_ids.index[:3]:
            names = df_sample[df_sample['id'] == idx]['name'].unique()
            print(f"     id={idx}: {list(names)}")

    # Check time periods
    print("\n4. Time period analysis:")
    print(f"   start_ unique values: {df_sample['start_'].nunique()}")
    print(f"   end_ unique values: {df_sample['end_'].nunique()}")

    # Check for overlapping time periods for same company
    print("\n5. Sample time series for a few companies:")
    sample_ids = df_sample['id'].unique()[:3]
    for sid in sample_ids:
        company_rows = df_sample[df_sample['id'] == sid][['start_', 'end_', 'name', 'ticker']]
        print(f"\n   id={sid}, rows={len(company_rows)}:")
        print(company_rows.to_string(index=False))

    # Check country and home_region
    print("\n6. Country vs home_region:")
    if 'country' in df_sample.columns and 'home_region' in df_sample.columns:
        same = (df_sample['country'] == df_sample['home_region']).all()
        print(f"   Always same: {same}")
        if not same:
            diff = df_sample[df_sample['country'] != df_sample['home_region']]
            print(f"   Different in {len(diff)} rows")
            print("   Sample differences:")
            print(diff[['country', 'home_region']].head())

else:
    print("No data read")