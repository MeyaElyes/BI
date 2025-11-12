"""
Script to connect to PostgreSQL database and check loaded data
"""
from sqlalchemy import create_engine, text
import pandas as pd

def check_database():
    """Connect to the database and display table contents"""
    
    # Database connection string
    connection_string = "postgresql+psycopg2://etl_user:etl_pass@127.0.0.1:5433/finance_db"
    
    try:
        print("Connecting to database...")
        engine = create_engine(connection_string)
        
        with engine.connect() as conn:
            print("✓ Connected successfully!\n")
            
            # Check if schema exists
            print("=" * 60)
            print("CHECKING SCHEMA")
            print("=" * 60)
            result = conn.execute(text("""
                SELECT schema_name 
                FROM information_schema.schemata 
                WHERE schema_name = 'finance_dw'
            """))
            schema = result.fetchone()
            if schema:
                print("✓ Schema 'finance_dw' exists\n")
            else:
                print("✗ Schema 'finance_dw' does not exist\n")
                return
            
            # Check if table exists
            print("=" * 60)
            print("CHECKING TABLE")
            print("=" * 60)
            result = conn.execute(text("""
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = 'finance_dw' 
                AND table_name = 'financial_data'
            """))
            table = result.fetchone()
            if table:
                print("✓ Table 'financial_data' exists\n")
            else:
                print("✗ Table 'financial_data' does not exist\n")
                return
            
            # Get row count
            print("=" * 60)
            print("TABLE STATISTICS")
            print("=" * 60)
            result = conn.execute(text("SELECT COUNT(*) FROM finance_dw.financial_data"))
            count = result.scalar()
            print(f"Total rows: {count}\n")
            
            if count > 0:
                # Get column names
                result = conn.execute(text("""
                    SELECT column_name, data_type 
                    FROM information_schema.columns 
                    WHERE table_schema = 'finance_dw' 
                    AND table_name = 'financial_data'
                    ORDER BY ordinal_position
                """))
                columns = result.fetchall()
                print("Columns:")
                for col_name, col_type in columns:
                    print(f"  - {col_name} ({col_type})")
                
                # Show sample data
                print("\n" + "=" * 60)
                print("SAMPLE DATA (first 5 rows)")
                print("=" * 60)
                df = pd.read_sql("SELECT * FROM finance_dw.financial_data LIMIT 5", conn)
                print(df.to_string())
                
                # Show statistics
                print("\n" + "=" * 60)
                print("DATA SUMMARY")
                print("=" * 60)
                result = conn.execute(text("""
                    SELECT 
                        COUNT(DISTINCT municipalite) as unique_municipalities,
                        COUNT(DISTINCT code_geo) as unique_geo_codes
                    FROM finance_dw.financial_data
                """))
                stats = result.fetchone()
                if stats:
                    print(f"Unique municipalities: {stats[0]}")
                    print(f"Unique geo codes: {stats[1]}")
            else:
                print("Table is empty - no data has been loaded yet.")
        
        print("\n" + "=" * 60)
        print("✓ DATABASE CHECK COMPLETE")
        print("=" * 60)
        
    except Exception as e:
        print(f"\n✗ Error connecting to database: {e}")
        print("\nPossible issues:")
        print("  1. PostgreSQL container is not running")
        print("  2. Database credentials are incorrect")
        print("  3. Port 5433 is not accessible")
        print("\nTo start the database, run:")
        print("  docker-compose up -d")

if __name__ == "__main__":
    check_database()
