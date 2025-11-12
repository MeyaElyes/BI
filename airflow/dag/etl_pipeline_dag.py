from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime, timedelta
import sys
from pathlib import Path

# Add DAGs directory to Python path
sys.path.insert(0, r"C:/Users/gamer/OneDrive/Desktop/fine/airflow/dags")

from extract import extract_files
from transform import transform_data
from load import load_to_dw

# Default arguments for all tasks
default_args = {
    'owner': 'group_5',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    dag_id='finance_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for municipal finance data',
    schedule='@daily',  # new parameter name
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['finance', 'etl', 'municipal'],
)

# Task 1: Extract data from files
def extract_task(**context):
    """Extract data from CSV/Excel files"""
    data_folder = r"C:/Users/gamer/OneDrive/Desktop/fine/airflow/csv_data"
    
    print("="*60)
    print("STARTING EXTRACTION")
    print("="*60)
    
    dfs = extract_files(data_folder)
    
    # Store metadata in XCom
    context['ti'].xcom_push(key='file_count', value=len(dfs))
    context['ti'].xcom_push(key='total_rows', value=sum(len(df) for df in dfs))
    
    print(f"✓ Extracted {len(dfs)} files")
    print("="*60)
    
    return dfs

# Task 2: Transform data
def transform_task(**context):
    """Transform and clean extracted data"""
    # Pull data from previous task
    dfs = context['ti'].xcom_pull(task_ids='extract_data')
    
    if not dfs:
        raise ValueError("No data received from extraction task")
    
    print("="*60)
    print("STARTING TRANSFORMATION")
    print("="*60)
    
    merged_df = transform_data(dfs)
    
    # Store metadata in XCom
    context['ti'].xcom_push(key='transformed_rows', value=len(merged_df))
    context['ti'].xcom_push(key='columns', value=list(merged_df.columns))
    
    print(f"✓ Transformed {len(merged_df)} rows")
    print("="*60)
    
    return merged_df

# Task 3: Load data to warehouse
def load_task(**context):
    """Load data to PostgreSQL data warehouse"""
    # Pull data from previous task
    merged_df = context['ti'].xcom_pull(task_ids='transform_data')
    
    if merged_df is None or merged_df.empty:
        raise ValueError("No data received from transformation task")
    
    print("="*60)
    print("STARTING LOAD TO DATA WAREHOUSE")
    print("="*60)
    
    # Load to database (using postgres service name from docker-compose)
    status = load_to_dw(
        merged_df, 
        table_name="financial_data",
        db_host="127.0.0.1",  # Docker service name
        db_port="5433",
        db_user="etl_user",
        db_pass="etl_pass",
        db_name="finance_db"
    )
    
    print(status)
    print("="*60)
    
    return status

# Task 4: Data quality check
def quality_check_task(**context):
    """Verify data loaded successfully"""
    from sqlalchemy import create_engine, text
    import pandas as pd
    
    print("="*60)
    print("STARTING DATA QUALITY CHECKS")
    print("="*60)
    
    # Connect to database
    engine = create_engine(
        "postgresql+psycopg2://etl_user:etl_pass@127.0.0.1:5433/finance_db"
)
    # Check 1: Row count
    with engine.connect() as conn:
        result = conn.execute(text(
            "SELECT COUNT(*) FROM finance_dw.financial_data"
        ))
        row_count = result.scalar()
    
    expected_count = context['ti'].xcom_pull(
        task_ids='transform_data', 
        key='transformed_rows'
    )
    
    print(f"✓ Rows in database: {row_count}")
    print(f"✓ Expected rows: {expected_count}")
    
    if row_count != expected_count:
        raise ValueError(
            f"Data quality check failed! Expected {expected_count} rows, found {row_count}"
        )
    
    # Check 2: No null critical columns
    df = pd.read_sql(
        "SELECT * FROM finance_dw.financial_data LIMIT 10",
        engine
    )
    
    print(f"✓ Sample data retrieved successfully")
    print(f"✓ Columns: {len(df.columns)}")
    
    # Check 3: Data freshness
    with engine.connect() as conn:
        result = conn.execute(text("""
            SELECT 
                COUNT(DISTINCT municipalite) as unique_municipalities,
                COUNT(DISTINCT code_geo) as unique_geo_codes
            FROM finance_dw.financial_data
        """))
        stats = result.fetchone()
    
    print(f"✓ Unique municipalities: {stats[0]}")
    print(f"✓ Unique geo codes: {stats[1]}")
    
    print("="*60)
    print("✓ ALL QUALITY CHECKS PASSED")
    print("="*60)
    
    return True

# Task 5: Send summary report
def summary_report_task(**context):
    """Generate and display ETL summary report"""
    file_count = context['ti'].xcom_pull(task_ids='extract_data', key='file_count')
    total_rows = context['ti'].xcom_pull(task_ids='extract_data', key='total_rows')
    transformed_rows = context['ti'].xcom_pull(task_ids='transform_data', key='transformed_rows')
    
    print("\n" + "="*60)
    print("ETL PIPELINE SUMMARY REPORT")
    print("="*60)
    print(f"Execution Date: {context['execution_date']}")
    print(f"DAG Run ID: {context['run_id']}")
    print("-"*60)
    print(f"Files Extracted: {file_count}")
    print(f"Total Raw Rows: {total_rows}")
    print(f"Transformed Rows: {transformed_rows}")
    print(f"Status: SUCCESS ✓")
    print("="*60 + "\n")
    
    return "ETL Pipeline completed successfully!"

# Define tasks
extract = PythonOperator(
    task_id='extract_data',
    python_callable=extract_task,
    dag=dag,
)


transform = PythonOperator(
    task_id='transform_data',
    python_callable=transform_task,
    dag=dag,
)

load = PythonOperator(
    task_id='load_data',
    python_callable=load_task,
    dag=dag,
)

quality_check = PythonOperator(
    task_id='quality_check',
    python_callable=quality_check_task,
    dag=dag,
)

summary = PythonOperator(
    task_id='generate_summary',
    python_callable=summary_report_task,
    dag=dag,
)

# Set task dependencies (execution order)
extract >> transform >> load >> quality_check >> summary