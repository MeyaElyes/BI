import pandas as pd

def transform_data(dfs: list):
    """
    Transforms a list of DataFrames:
    - Standardizes column names
    - Fills missing values
    - Converts data types (date, amount)
    - Merges all DataFrames into a single DataFrame
    Returns the merged, cleaned DataFrame.
    """
    cleaned_dfs = []

    for df in dfs:
        # Standardize column names
        df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")
        
        # Handle missing values
        numeric_cols = df.select_dtypes(include='number').columns
        df[numeric_cols] = df[numeric_cols].fillna(0)
        
        string_cols = df.select_dtypes(include='object').columns
        df[string_cols] = df[string_cols].fillna('')
        
        # Convert data types
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
        if 'amount' in df.columns:
            df['amount'] = df['amount'].astype(float)
        
        cleaned_dfs.append(df)

    # Merge all DataFrames into one
    merged_df = pd.concat(cleaned_dfs, ignore_index=True)
    return merged_df
