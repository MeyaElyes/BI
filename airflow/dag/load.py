from sqlalchemy import create_engine, text  # ← ADD text import
import pandas as pd

def load_to_dw(df: pd.DataFrame, table_name: str,
               db_user="etl_user", db_pass="etl_pass",
               db_host="localhost", db_port="5432", db_name="finance_db",
               schema="finance_dw"):
    """
    Loads a Pandas DataFrame into a PostgreSQL data warehouse schema.
    Returns a success message.
    """
    try:
        # Create connection engine
        engine = create_engine(f"postgresql+psycopg2://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}")
        
        # Ensure schema exists
        with engine.connect() as conn:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
            conn.commit()
        
        # Load DataFrame into the specified schema
        df.to_sql(table_name, engine, schema=schema, if_exists='replace', index=False)
        
        return f"✓ Data successfully loaded into DW table '{schema}.{table_name}'"
    
    except Exception as e:
        return f"✗ Error loading data: {e}"