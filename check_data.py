from sqlalchemy import create_engine
import pandas as pd

engine = create_engine('postgresql+psycopg2://etl_user:etl_pass@localhost:5432/finance_db')

# Check if data loaded
try:
    df = pd.read_sql("SELECT * FROM finance_dw.financial_data LIMIT 10", engine)
    print("✓ Data loaded successfully!")
    print(f"\nFirst 10 rows:")
    print(df)
    
    # Get total count
    count = pd.read_sql("SELECT COUNT(*) as total FROM finance_dw.financial_data", engine)
    print(f"\n✓ Total rows in database: {count['total'].iloc[0]}")
    
    # Show columns
    print(f"\n✓ Columns: {list(df.columns)}")
    
except Exception as e:
    print(f"✗ Error: {e}")