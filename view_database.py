from sqlalchemy import create_engine, text
import pandas as pd

engine = create_engine('postgresql+psycopg2://etl_user:etl_pass@localhost:5432/finance_db')

print("="*80)
print("📊 FINANCE DATA WAREHOUSE - DATABASE VIEWER")
print("="*80)

# 1. Show all tables
print("\n1️⃣  TABLES IN DATABASE:")
print("-"*80)
tables_query = """
SELECT table_schema, table_name 
FROM information_schema.tables 
WHERE table_schema = 'finance_dw'
ORDER BY table_name
"""
tables = pd.read_sql(tables_query, engine)
print(tables.to_string(index=False))

# 2. Show table info
print("\n2️⃣  TABLE INFORMATION:")
print("-"*80)
info_query = """
SELECT 
    column_name,
    data_type,
    is_nullable
FROM information_schema.columns 
WHERE table_schema = 'finance_dw' 
  AND table_name = 'financial_data'
ORDER BY ordinal_position
"""
columns_info = pd.read_sql(info_query, engine)
print(columns_info.to_string(index=False))

# 3. Show data summary
print("\n3️⃣  DATA SUMMARY:")
print("-"*80)
summary_query = """
SELECT 
    COUNT(*) as total_rows,
    COUNT(DISTINCT municipalite) as unique_municipalities,
    COUNT(DISTINCT code_geo) as unique_geo_codes
FROM finance_dw.financial_data
"""
summary = pd.read_sql(summary_query, engine)
print(summary.to_string(index=False))

# 4. Show sample data (formatted better)
print("\n4️⃣  SAMPLE DATA (First 10 rows):")
print("-"*80)
sample_query = """
SELECT 
    municipalite,
    code_geo,
    "2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__" as budget_2017,
    "2017_-_dépenses_totales_du_consel_municipal_x_estimations_pél" as depenses_2017
FROM finance_dw.financial_data
LIMIT 10
"""
sample = pd.read_sql(sample_query, engine)
print(sample.to_string(index=False))

# 5. Show all data (scrollable)
print("\n5️⃣  ALL DATA:")
print("-"*80)
all_data = pd.read_sql("SELECT * FROM finance_dw.financial_data", engine)
print(f"Total Rows: {len(all_data)}")
print(f"Total Columns: {len(all_data.columns)}")
print("\nColumn Names:")
for i, col in enumerate(all_data.columns, 1):
    print(f"  {i}. {col}")

# Option to export to Excel for easier viewing
print("\n" + "="*80)
export = input("\n💾 Export full data to Excel? (y/n): ")
if export.lower() == 'y':
    all_data.to_excel('database_export.xlsx', index=False)
    print("✓ Exported to: database_export.xlsx")

print("\n" + "="*80)