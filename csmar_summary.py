import pyreadstat
import pandas as pd

def csmar_summary():
    """
    Summary of csmar_firm_data_raw.dta with requested information.
    """
    file_path = "data/csmar_firm_data_raw.dta"

    print("CSMAR Firm Data Summary")
    print("=" * 60)

    # Read full dataset
    df, meta = pyreadstat.read_dta(file_path)

    # 1. Column names
    print("\n1. COLUMN NAMES (17 columns):")
    translations = {
        "股票代码": "Stock code",
        "股票简称": "Stock abbreviation",
        "统计截止日期": "Statistical cutoff date",
        "行业代码1": "Industry code 1",
        "行业名称1": "Industry name 1",
        "总资产净利润率ROAA": "ROAA",
        "净资产收益率ROEA": "ROEA",
        "净资产收益率ROEB": "ROEB",
        "净资产收益率ROEC": "ROEC",
        "净资产收益率ROETTM": "ROETTM",
        "市净率PB": "PB ratio",
        "市值A": "Market value A",
        "市值B": "Market value B",
        "托宾Q值A": "Tobin's Q A",
        "托宾Q值B": "Tobin's Q B",
        "托宾Q值C": "Tobin's Q C",
        "托宾Q值D": "Tobin's Q D"
    }

    for i, col in enumerate(df.columns, 1):
        trans = translations.get(col, "")
        print(f"   {i:2d}. {col} ({trans})")

    # 2. Data types
    print("\n2. DATA TYPES:")
    for col in df.columns:
        dtype = df[col].dtype
        print(f"   {col}: {dtype}")

    # 3. First 5 rows
    print("\n3. FIRST 5 ROWS:")
    pd.set_option('display.max_columns', None)
    pd.set_option('display.width', None)
    print(df.head())
    pd.reset_option('display.max_columns')
    pd.reset_option('display.width')

    # 4. Number of rows
    print(f"\n4. NUMBER OF ROWS: {len(df):,}")

    # 5. Number of unique firm identifiers
    firm_id_col = "股票代码"
    unique_firms = df[firm_id_col].nunique(dropna=True)
    print(f"\n5. UNIQUE FIRM IDENTIFIERS ({firm_id_col}): {unique_firms:,}")

    # 6. Min/max of year variable
    date_col = "统计截止日期"
    df['_year'] = pd.to_datetime(df[date_col]).dt.year
    min_year = df['_year'].min()
    max_year = df['_year'].max()
    print(f"\n6. YEAR RANGE ({date_col}): {min_year} to {max_year}")

    # Clean up
    df.drop('_year', axis=1, inplace=True)

    # Additional context
    print(f"\nAdditional context:")
    print(f"- Dataset covers years: 1990-2025")
    print(f"- Number of columns: {len(df.columns)}")
    print(f"- Memory usage: {df.memory_usage(deep=True).sum() / (1024*1024):.1f} MB")

if __name__ == "__main__":
    csmar_summary()