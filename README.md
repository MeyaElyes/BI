# 🏦 Finance ETL Pipeline Project

An automated ETL (Extract, Transform, Load) pipeline for municipal finance data with Apache Airflow orchestration and PostgreSQL data warehouse.

## 📋 Table of Contents
- [Project Overview](#project-overview)
- [Features](#features)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Usage](#usage)
- [Airflow DAG](#airflow-dag)
- [Database Schema](#database-schema)
- [Data Analysis](#data-analysis)
- [Troubleshooting](#troubleshooting)

---

## 🎯 Project Overview

This project implements an automated ETL pipeline that:
- **Extracts** financial data from CSV and Excel files
- **Transforms** and cleans the data (standardizes columns, handles missing values, fixes dates)
- **Loads** data into a PostgreSQL data warehouse
- **Validates** data quality after loading
- **Reports** execution statistics and results
- **Schedules** automatic daily runs using Apache Airflow

**Use Case:** Municipal finance budget and expense tracking for Tunisian municipalities (2017 data)

**Data:** 279 records from 263 unique municipalities with budget, expense, and revenue information

---

## ✨ Features

- ✅ **Multi-format Support**: Reads CSV and Excel (XLSX) files
- ✅ **Automated Scheduling**: Apache Airflow DAG runs daily at midnight
- ✅ **Robust Error Handling**: Retries failed tasks automatically (2 attempts)
- ✅ **Data Cleaning**: Standardizes column names, handles missing values, converts data types
- ✅ **PostgreSQL Integration**: Automatic schema creation and data loading
- ✅ **Data Quality Checks**: Validates row counts, queries sample data, verifies statistics
- ✅ **Execution Monitoring**: Web UI to track pipeline runs and view logs
- ✅ **Summary Reports**: Detailed execution reports after each run
- ✅ **UTF-8 Support**: Handles Arabic text (بلدية) correctly
- ✅ **Modular Design**: Shared code between standalone and Airflow execution

---

## 📁 Project Structure

```
fine/
├── airflow/
│   ├── dag/
│   │   ├── etl_pipeline_dag.py    # Airflow DAG definition
│   │   ├── extract.py             # Data extraction module
│   │   ├── transform.py           # Data transformation module
│   │   └── load.py                # Data loading module
│   ├── csv_data/                   # Raw data files
│   │   ├── file1.xlsx             # Municipality budget data (264 rows)
│   │   └── file2.csv              # Additional finance data (15 rows)
│   ├── logs/                       # Airflow task logs
│   └── plugins/                    # Airflow plugins (if needed)
│
├── etl_pipeline.py                 # Standalone ETL script (for manual runs)
├── check_database.py               # Database connection and data verification
├── check_data.py                   # Quick data validation
├── view_database.py                # Interactive database viewer
│
├── .env                            # Environment variables (DB credentials, Airflow config)
├── .dockerignore                   # Docker ignore patterns
├── docker-compose.yml              # Docker services configuration
├── requirements.txt                # Python dependencies
├── venv/                          # Python virtual environment
└── README.md                      # This file
```

---

## 🔧 Prerequisites

### Software Requirements
- **Python** 3.11 or higher
- **PostgreSQL** 15 or higher
- **Apache Airflow** 2.8+ (optional - for automated scheduling)
- **pip** (Python package manager)

### Python Packages
```txt
pandas
openpyxl
sqlalchemy
psycopg2-binary
apache-airflow (optional)
```

---

## 🚀 Installation

### Step 1: Clone/Download Project
```powershell
# Navigate to project directory
cd C:\Users\gamer\OneDrive\Desktop\fine
```

### Step 2: Create Virtual Environment
```powershell
# Create virtual environment
python -m venv venv

# Activate virtual environment (Windows)
.\venv\Scripts\Activate.ps1

# If you get execution policy error:
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

### Step 3: Install Python Dependencies
```powershell
pip install -r requirements.txt
```

### Step 4: Setup PostgreSQL Database

**Option A: Local PostgreSQL Installation**

1. Download PostgreSQL from https://www.postgresql.org/download/windows/
2. Install with default settings (remember the password)
3. Open SQL Shell (psql) or pgAdmin

**Option B: Docker (Recommended)**

Already configured in `docker-compose.yml` - see Docker section below.

### Step 5: Create Database and User

Open PostgreSQL terminal (psql):
```powershell
# Connect as postgres user
psql -U postgres -h localhost
```

Run these SQL commands:
```sql
CREATE DATABASE finance_db;
CREATE USER etl_user WITH PASSWORD 'etl_pass';
GRANT ALL PRIVILEGES ON DATABASE finance_db TO etl_user;
ALTER USER etl_user CREATEDB;
\q
```

### Step 6: Verify Setup
```powershell
# Test database connection
python check_database.py

# Should show: ✗ Schema 'finance_dw' does not exist (expected before first run)
```

---

## 📊 Usage

### Option 1: Manual Execution (Standalone Script)

#### 1. Place Your Data Files
Data files are already in:
```
airflow/csv_data/
├── file1.xlsx (264 rows)
└── file2.csv (15 rows)
```

#### 2. Run the ETL Pipeline
```powershell
# From project root
python etl_pipeline.py "C:\Users\gamer\OneDrive\Desktop\fine\airflow\csv_data"
```

**Expected Output:**
```
✓ Extracted: file1.xlsx (264 rows)
✓ Extracted: file2.csv (15 rows)
✓ Data successfully loaded into DW table 'finance_dw.financial_data'
```

#### 3. Verify Data Loaded
```powershell
python check_database.py
```

**Expected Output:**
```
✓ Schema 'finance_dw' exists
✓ Table 'financial_data' exists
Total rows: 279
Unique municipalities: 263
```

---

### Option 2: Automated Scheduling (Airflow DAG)

#### Prerequisites
- Airflow installed and running
- DAG file located at: `airflow/dag/etl_pipeline_dag.py`

#### Access Airflow Web UI
```
URL: http://localhost:8082
Login: admin / admin
```

#### Enable and Run DAG
1. Find `finance_etl_pipeline` in DAG list
2. Toggle switch to **ON**
3. Click ▶️ play button to trigger manually
4. Or wait for automatic midnight run

#### Monitor Execution
- **Graph View**: Visual pipeline flow
- **Grid View**: Execution history
- **Logs**: Click task → View Log
- **Status Colors**:
  - 🟢 Green = Success
  - 🔴 Red = Failed
  - 🟡 Yellow = Running

#### DAG Tasks (Executed in Order)
1. **extract_data** - Reads CSV/Excel files
2. **transform_data** - Cleans and merges data
3. **load_data** - Saves to PostgreSQL
4. **quality_check** - Validates data integrity
5. **generate_summary** - Creates execution report

---

### Option 3: Database Inspection Scripts

#### Quick Data Check
```powershell
python check_data.py
```

#### Interactive Database Viewer
```powershell
python view_database.py
```

#### Check Database with Full Details
```powershell
python check_database.py
```

Shows:
- Schema existence
- Table existence
- Row counts
- Column names and types
- Sample data (first 5 rows)
- Statistics (unique values)

---

## � Airflow DAG

### DAG Configuration

**File:** `airflow/dag/etl_pipeline_dag.py`

**Schedule:** `@daily` (runs at midnight every day)

**Owner:** group_5

**Retry Policy:** 2 retries with 5-minute delay

### Task Flow

```
extract_data → transform_data → load_data → quality_check → generate_summary
```

### Task Details

#### 1. **extract_data**
- Reads files from `airflow/csv_data/`
- Uses `extract_files()` from `extract.py`
- Stores metadata: file_count, total_rows
- Returns: List of DataFrames

#### 2. **transform_data**
- Receives DataFrames from extract_data
- Uses `transform_data()` from `transform.py`
- Cleans and standardizes data
- Stores metadata: transformed_rows, columns
- Returns: Single merged DataFrame

#### 3. **load_data**
- Receives merged DataFrame from transform_data
- Uses `load_to_dw()` from `load.py`
- Connects to PostgreSQL at 127.0.0.1:5433
- Loads to: `finance_dw.financial_data`
- Returns: Success/error status

#### 4. **quality_check**
- Validates row count matches transformation
- Queries sample data (10 rows)
- Checks unique municipalities and geo codes
- Fails pipeline if validation fails

#### 5. **generate_summary**
- Pulls metadata from previous tasks
- Displays execution report:
  - Files extracted
  - Total rows processed
  - Execution date and run ID
  - Overall status

### Modifying the Schedule

Edit `etl_pipeline_dag.py`:

```python
dag = DAG(
    'finance_etl_pipeline',
    schedule='@daily',     # Change this
    # Options:
    # '@hourly'           # Every hour
    # '@weekly'           # Every Sunday at midnight
    # '0 2 * * *'         # Every day at 2 AM
    # '0 */6 * * *'       # Every 6 hours
    # None                # Manual trigger only
)
```

### Shared Modules

Both `etl_pipeline.py` and `etl_pipeline_dag.py` use the same core modules:
- ✅ `extract.py` - Data extraction logic
- ✅ `transform.py` - Data transformation logic
- ✅ `load.py` - Data loading logic

**Benefit:** Single source of truth - fix bugs once, both scripts benefit

---

## �🗄️ Database Schema

### Schema Name
`finance_dw` (Finance Data Warehouse)

### Main Table: `financial_data`

| Column Name | Type | Description |
|-------------|------|-------------|
| `بلدية` | TEXT | Municipality name (Arabic) |
| `municipalite` | TEXT | Municipality name (French) |
| `code_geo` | TEXT | Geographic code |
| `2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__` | FLOAT | Total budget resources 2017 |
| `2017_-_dépenses_totales_du_consel_municipal_x_estimations_pél` | FLOAT | Total estimated expenses 2017 |
| `2017_-_dépenses_totales_du_conseil_municipal_x_dépenses_réal` | FLOAT | Total realized expenses 2017 |
| `2017_-_%_des_dépenses_par_rapport_a_la_ressource` | FLOAT | Expense percentage vs resources |

**Total Rows:** 279 municipalities  
**Last Updated:** [Date of last ETL run]

---

## 📈 Data Analysis

### Common Queries

#### 1. Top 10 Municipalities by Budget
```sql
SELECT 
    municipalite,
    "2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__" as budget_total
FROM finance_dw.financial_data
WHERE "2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__" IS NOT NULL
ORDER BY budget_total DESC
LIMIT 10;
```

#### 2. Budget vs Expenses Comparison
```sql
SELECT 
    municipalite,
    "2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__" as budget,
    "2017_-_dépenses_totales_du_consel_municipal_x_estimations_pél" as expenses,
    ("2017_-_dépenses_totales_du_consel_municipal_x_estimations_pél" / 
     "2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__" * 100) as expense_percentage
FROM finance_dw.financial_data
WHERE "2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__" > 0
ORDER BY expense_percentage DESC;
```

#### 3. Total Statistics
```sql
SELECT 
    COUNT(*) as total_municipalities,
    SUM("2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__") as total_budget,
    AVG("2017_-_ressources_budgétaires_totales_du_conseil_municipal_x__") as avg_budget
FROM finance_dw.financial_data;
```

### Using Python
```python
from sqlalchemy import create_engine
import pandas as pd

engine = create_engine('postgresql+psycopg2://etl_user:etl_pass@localhost:5432/finance_db')
df = pd.read_sql("SELECT * FROM finance_dw.financial_data", engine)

# Your analysis here
print(df.describe())
```

---

## 🛠️ Module Documentation

### `extract.py`
**Purpose:** Extracts data from CSV and Excel files

**Key Function:**
```python
extract_files(data_folder: str) -> List[pd.DataFrame]
```
- Reads all CSV, XLSX, and XLS files from specified folder
- Returns list of DataFrames
- Handles errors gracefully and continues processing

### `transform.py`
**Purpose:** Cleans and standardizes data

**Key Function:**
```python
transform_data(dfs: list) -> pd.DataFrame
```
- Standardizes column names (lowercase, underscores)
- Fills missing values (0 for numbers, empty string for text)
- Converts date and amount columns to proper types
- Merges all DataFrames into single dataset

### `load.py`
**Purpose:** Loads data into PostgreSQL

**Key Function:**
```python
load_to_dw(df: pd.DataFrame, table_name: str, **kwargs) -> str
```
- Creates schema if not exists
- Loads DataFrame to PostgreSQL table
- Returns success/error message

### `etl_pipeline.py`
**Purpose:** Standalone orchestrator for manual execution

**Usage:**
```powershell
python etl_pipeline.py [data_folder_path]
```

**Workflow:**
1. Validates data folder exists
2. Calls extract_files()
3. Calls transform_data()
4. Calls load_to_dw()
5. Reports status

**When to use:** Testing, development, one-time loads

### `etl_pipeline_dag.py`
**Purpose:** Airflow DAG for automated scheduling

**Features:**
- Scheduled execution
- Web UI monitoring
- Task retry logic
- Detailed logging
- Quality validation
- Summary reports

**When to use:** Production, automated daily runs

---

## 🐛 Troubleshooting

### Issue: "psycopg2.OperationalError: connection refused"
**Solution:**
```powershell
# Check if PostgreSQL is running (Windows)
# Open Services and look for "postgresql"

# Or test connection
psql -U etl_user -d finance_db -h localhost
```

### Issue: Airflow DAG not showing up
**Solution:**
```powershell
# Check DAG file for syntax errors
python airflow/dag/etl_pipeline_dag.py

# Should run without errors
```

### Issue: "No module named 'extract'"
**Solution:**
The DAG file adds the path automatically. If running standalone:
```python
import sys
sys.path.insert(0, r"C:/Users/gamer/OneDrive/Desktop/fine/airflow/dag")
```

### Issue: "provide_context=True is deprecated"
**Solution:**
Already fixed! Modern Airflow automatically provides context to `**context` parameters. No `provide_context=True` needed.

### Issue: Database port mismatch
**Current Configuration:**
- Standalone script: Port 5432
- Airflow DAG: Port 5433 (Docker)

Update ports in scripts if using different setup.

### Issue: "relation does not exist"
**Solution:**
```powershell
# Run ETL pipeline first to create schema and table
python etl_pipeline.py "C:\Users\gamer\OneDrive\Desktop\fine\airflow\csv_data"

# Then try querying
python check_database.py
```

### Issue: "No module named 'openpyxl'"
**Solution:**
```powershell
pip install openpyxl pandas sqlalchemy psycopg2-binary
```

---

## 🔐 Security Notes

**⚠️ Important:** This is a development setup. For production:

1. **Change default credentials:**
   - Database password: `etl_pass` → Use strong password
   - Store credentials in environment variables

2. **Use environment variables:**
```python
import os
db_pass = os.getenv('DB_PASSWORD', 'etl_pass')
```

3. **Restrict database access:**
   - Configure `pg_hba.conf` for specific IPs
   - Use SSL connections

---

## 📝 Configuration

### Environment Variables

Configured in `.env` file:
```bash
# Airflow Configuration
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin

# Database Configuration
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow

# ETL Database Configuration
ETL_DB_HOST=postgres
ETL_DB_PORT=5432
ETL_DB_NAME=finance_db
ETL_DB_USER=etl_user
ETL_DB_PASS=etl_pass
```

### Database Connection Settings

Default configuration:
```python
db_user = "etl_user"       # Database username
db_pass = "etl_pass"       # Database password
db_host = "localhost"      # Database host (127.0.0.1)
db_port = "5432"           # Database port (5433 for Docker)
db_name = "finance_db"     # Database name
schema = "finance_dw"      # Schema name
```

### Data Folder Location

**Airflow DAG:** `C:/Users/gamer/OneDrive/Desktop/fine/airflow/csv_data`

**Standalone Script:** Defaults to `csv_data/` in project root, but can be specified:
```powershell
python etl_pipeline.py "path/to/data"
```

---

## 🚀 Current Status & Next Steps

### ✅ What's Working
- [x] ETL core modules (extract, transform, load)
- [x] Standalone ETL pipeline script
- [x] Airflow DAG (syntax validated, no errors)
- [x] PostgreSQL database connection
- [x] Data successfully loaded (279 rows from 263 municipalities)
- [x] Database verification scripts
- [x] Environment configuration (.env file)
- [x] Virtual environment with all dependencies

### 🔄 What's in Progress
- [ ] Docker containerization (optional)
- [ ] Airflow deployment and testing

### 📋 Recommended Next Steps

1. **For Manual Use:**
   - Run `python etl_pipeline.py "airflow/csv_data"` to refresh data
   - Use `python check_database.py` to verify

2. **For Automated Scheduling:**
   - Install and configure Apache Airflow
   - Copy DAG file to Airflow DAGs folder
   - Enable DAG in Airflow UI
   - Monitor automated runs

3. **For Analysis:**
   - Use provided SQL queries
   - Create visualizations with Python/Tableau/Power BI
   - Export data for reporting

---

## 📚 Additional Resources

### Tools Used
- **Python**: https://www.python.org/
- **PostgreSQL**: https://www.postgresql.org/docs/
- **Pandas**: https://pandas.pydata.org/docs/
- **SQLAlchemy**: https://docs.sqlalchemy.org/
- **Apache Airflow**: https://airflow.apache.org/docs/

### GUI Tools for PostgreSQL
- **pgAdmin**: https://www.pgadmin.org/
- **DBeaver**: https://dbeaver.io/
- **DataGrip**: https://www.jetbrains.com/datagrip/

---

## 👥 Project Info

**Project Type:** Data Engineering / ETL Pipeline  
**Use Case:** Municipal Finance Data Processing  
**Data Source:** Tunisian Municipality Financial Records (2017)  
**Language:** Python 3.11+  
**Database:** PostgreSQL 15  
**Orchestration:** Apache Airflow 2.8  

**Status:** ✅ Core functionality complete and tested

---

## 📄 License

This project is for educational/internal use. Modify as needed for your organization.

### Learning Resources
- ETL Best Practices: https://www.sqlshack.com/etl-best-practices/
- Data Warehousing: https://www.kimballgroup.com/

---

## 📄 License

This project is open source and available under the MIT License.

---

## 👥 Authors

**Your Name** - Data Engineer  
**Email:** your.email@example.com  
**GitHub:** https://github.com/yourusername

---

## 🙏 Acknowledgments

- Municipal finance data source: [Data Source Name]
- Project supervised by: [Supervisor Name]
- Course: Business Intelligence & Data Warehousing

---

## 📞 Support

For questions or issues:
1. Check the [Troubleshooting](#troubleshooting) section
2. Review PostgreSQL logs: `tail -f /var/log/postgresql/postgresql-*.log`
3. Contact the project maintainer

---

**Last Updated:** November 2024  
**Version:** 1.0.0

---

## ⚡ Quick Start Cheatsheet

```bash
# 1. Setup
pip install pandas sqlalchemy psycopg2-binary openpyxl xlrd
psql -U postgres -c "CREATE DATABASE finance_db;"

# 2. Run ETL
python etl_pipeline.py

# 3. Check Data
python check_data.py

# 4. View in Database
python view_database.py

# 5. Analyze
python analyze_data.py
```

✅ **Project Complete!** Your finance data is now in a data warehouse ready for analysis.