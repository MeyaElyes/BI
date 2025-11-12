import pandas as pd
import os
from typing import List

def extract_files(data_folder: str) -> List[pd.DataFrame]:
    """
    Extracts all CSV and Excel files from the given folder.
    Returns a list of DataFrames.
    """
    if not os.path.exists(data_folder):
        raise FileNotFoundError(f"Data folder not found: {data_folder}")
    
    files = os.listdir(data_folder)
    all_dfs = []

    for file in files:
        file_path = os.path.join(data_folder, file)
        
        try:
            # Read file based on extension
            if file.endswith('.csv'):
                df = pd.read_csv(file_path)
                print(f"✓ Extracted: {file} ({len(df)} rows)")
            elif file.endswith('.xlsx') or file.endswith('.xls'):
                df = pd.read_excel(file_path)
                print(f"✓ Extracted: {file} ({len(df)} rows)")
            else:
                continue
            
            all_dfs.append(df)
        
        except Exception as e:
            print(f"⚠ Warning: Failed to read {file}: {e}")
            continue
    
    if not all_dfs:
        raise ValueError("No valid CSV/Excel files found to extract")
    
    return all_dfs