# etl_pipeline.py
from pathlib import Path
import sys
import pandas as pd

# Add airflow/dag to path to find extract, transform, load modules
sys.path.insert(0, str(Path(__file__).parent / "airflow" / "dag"))

from extract import extract_files
from transform import transform_data
from load import load_to_dw
from sqlalchemy import create_engine, text  


def ensure_schema(engine, schema_name: str = "finance_dw"):
    """Create schema if it doesn't exist."""
    with engine.connect() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema_name}"))  # ← ADD text()
        conn.commit()  # ← ADD commit

def main(data_folder: str = None):
    # Resolve data folder: default to workspace csv_data
    if data_folder is None:
        data_folder = Path(__file__).parent / "csv_data"
    else:
        data_folder = Path(data_folder)

    if not data_folder.exists():
        print(f"Data folder does not exist: {data_folder}")
        return

    # --- Step 1: Extract ---
    try:
        dfs = extract_files(str(data_folder))
    except Exception as e:
        print(f"Extraction failed: {e}")
        return

    if not dfs:
        print(f"No data files found in {data_folder}. Nothing to do.")
        return

    # --- Step 2: Transform ---
    try:
        merged_df = transform_data(dfs)
    except Exception as e:
        print(f"Transformation failed: {e}")
        return

    if merged_df.empty:
        print("Transformed DataFrame is empty. Nothing to load.")
        return

    # --- Step 3: Load into DW ---
    engine = create_engine("postgresql+psycopg2://etl_user:etl_pass@localhost:5433/finance_db")
    try:
        ensure_schema(engine, "finance_dw")
    except Exception as e:
        print(f"Could not ensure schema: {e}")
        # continue; load_to_dw will still attempt to write (it will fail if schema missing)

    status = load_to_dw(
        merged_df, 
        table_name="financial_data",
        db_host="localhost",
        db_port="5433"
    )
    print(status)


if __name__ == "__main__":
    # Allow optional command-line override for data folder
    import sys
    folder = sys.argv[1] if len(sys.argv) > 1 else None
    main(folder)
